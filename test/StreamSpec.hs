{-# LANGUAGE OverloadedStrings #-}
module StreamSpec (spec) where

import Control.Monad (forM_)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.IORef
import qualified Data.Text.Encoding as T
import qualified OpenAI.Responses as R
import OpenAI.Responses.API
import OpenAI.Responses.Stream
import SseFixture (frame, snapshot, terminalFrameBytes)
import Test.Hspec
import Test.QuickCheck

spec :: Spec
spec = do
  it "delivers the same Unicode delta and terminal response at arbitrary byte boundaries" $
    property $ forAll (listOf1 (chooseInt (1, 23))) $ \sizes -> ioProperty $ do
      observed <- run (chunks (cycle sizes) transcript)
      pure (observed == ([TextDelta "żółć"], Right (Response "r" Completed [])))
  it "handles a split at every byte" $
    run (chunks (repeat 1) transcript) `shouldReturn` ([TextDelta "żółć"], Right (Response "r" Completed []))
  describe "SSE wire framing" $ do
    let bom = "\xef\xbb\xbf"
        notice = frame "{\"type\":\"response.output_text.delta\",\"delta\":\"first\"}"
        finish = terminalFrameBytes "completed" "r"
        result = Right (Response "r" Completed [])
        errorFrame = frame "{\"type\":\"error\",\"code\":\"server_error\",\"param\":null,\"sequence_number\":1,\"message\":\"try later\"}"
    it "preserves a first error after a fragmented BOM" $
      run (chunks (repeat 1) (bom <> errorFrame <> finish)) `shouldReturn`
        ([], Left (ServiceEvent (ServiceError (Just "server_error") "try later")))
    it "skips exactly one BOM and only at stream start" $ do
      run [bom <> bom <> notice <> finish] `shouldReturn` ([], result)
      run [notice <> bom <> notice <> finish] `shouldReturn` ([TextDelta "first"], result)
    it "delivers repeated events with every delimiter and BOM split at byte boundaries" $
      forM_ ["\r", "\n", "\r\n"] $ \ending -> do
        let body = BS.intercalate ending (BS.split 10 (notice <> notice <> finish))
        run (chunks (repeat 1) (bom <> body)) `shouldReturn` ([TextDelta "first", TextDelta "first"], result)
    it "dispatches each CR-only frame before pulling again" $ do
      emitted <- newIORef []
      inputs <- newIORef [notice, finish]
      let pull = do
            remaining <- readIORef inputs
            case remaining of
              first:rest -> do
                writeIORef inputs rest
                if null rest then readIORef emitted `shouldReturn` [TextDelta "first"] else pure ()
                pure (BS.map (\w -> if w == 10 then 13 else w) first)
              [] -> fail "reader pulled past the complete terminal frame"
      readEventStream pull (\e -> modifyIORef' emitted (e:)) `shouldReturn` result
    it "keeps a CR-terminated data line provisional without a blank line" $
      run [BS.takeWhile (/= 10) finish <> "\r"] `shouldReturn` ([], Left Interrupted)
  it "keeps partial text provisional after disconnect" $
    run [delta] `shouldReturn` ([TextDelta "żółć"], Left Interrupted)
  it "handles an incomplete terminal" $
    run [terminalFrameBytes "incomplete" "r"]
      `shouldReturn` ([], Right (Response "r" (Incomplete Nothing) []))
  it "retains a service error event" $
    run ["data: {\"type\":\"error\",\"code\":\"server_error\",\"param\":null,\"sequence_number\":1,\"message\":\"try later\"}\n\n"]
      `shouldReturn` ([], Left (ServiceEvent (ServiceError (Just "server_error") "try later")))
  it "delivers refusal deltas before a failed terminal response" $
    run ["data: {\"type\":\"response.refusal.delta\",\"delta\":\"declined\"}\n\n",
         terminalFrameBytes "failed" "r"]
      `shouldReturn` ([RefusalDelta "declined"], Right (Response "r" (Failed Nothing) []))
  it "delivers multipart text and tool fragments in order even at every byte boundary" $ do
    let frames = delta <> multipartToolTranscript <> delta <> completed
    run (chunks (repeat 1) frames) `shouldReturn`
      ([TextDelta "żółć", FunctionCallArgumentsDelta functionPart, CustomToolCallInputDelta customPart,
        FunctionCallArgumentsDelta functionTail, MCPCallArgumentsDelta mcpPart, TextDelta "żółć"],
       Right (Response "r" Completed []))
  it "delivers duplicate delta frames as received before the first terminal event" $
    run [functionFrame <> functionFrame <> completed <> completed <> functionFrame] `shouldReturn`
      ([FunctionCallArgumentsDelta functionPart, FunctionCallArgumentsDelta functionPart],
       Right (Response "r" Completed []))
  it "reports unknown events by type and continues until a real terminal event" $
    run [unknownFrame <> functionFrame <> completed] `shouldReturn`
      ([OtherEvent "response.future.done", FunctionCallArgumentsDelta functionPart],
       Right (Response "r" Completed []))
  it "keeps an unknown event and an interrupted tool fragment provisional at EOF" $
    run [unknownFrame <> functionFrame] `shouldReturn`
      ([OtherEvent "response.future.done", FunctionCallArgumentsDelta functionPart], Left Interrupted)
  it "rejects malformed known tool deltas instead of reporting them as unknown" $
    forM_ ["response.function_call_arguments.delta", "response.custom_tool_call_input.delta",
           "response.mcp_call_arguments.delta"] $ \kind -> do
      (events, result) <- run ["data: {\"type\":\"" <> kind <> "\",\"delta\":\"part\"}\n\n" <> completed]
      events `shouldBe` []
      result `shouldSatisfy` isInvalidEvent
  it "accepts a pinned terminal whose response omits status" $
    run [terminalFrameBytes "completed" "r"] `shouldReturn` ([], Right (Response "r" Completed []))
  it "rejects invalid terminal frames in legacy, stable and beta readers" $
    forM_ [ frame ("{\"type\":\"response.completed\",\"sequence_number\":9,\"response\":" <>
                   snapshot "r" ",\"status\":\"completed\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"}" <> "}")
          , frame "{\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"output\":[]}}"
          , frame ("{\"type\":\"response.completed\",\"sequence_number\":9,\"response\":" <>
                   snapshot "r" ",\"status\":\"incomplete\",\"incomplete_details\":null" <> "}")
          ] $ \bad -> do
      (events, result) <- run [bad]
      events `shouldBe` []
      result `shouldSatisfy` isInvalidEvent
      (_, stable) <- runWith readTypedEventStream [bad]
      stable `shouldSatisfy` isInvalidEvent
      (_, beta) <- runWith readBetaEventStream [bad]
      beta `shouldSatisfy` isInvalidEvent
  it "preserves a beta partial outcome and reports a beta service error as terminal" $ do
    (_, partial) <- runWith readBetaEventStream [terminalFrameBytes "incomplete" "r"]
    case partial of
      Right (R.Partial response) -> R.betaResponseId response `shouldBe` "r"
      other -> expectationFailure ("expected beta partial response, got " ++ show other)
    (events, terminalError) <- runWith readBetaEventStream
      [frame "{\"type\":\"error\",\"code\":\"server_error\",\"param\":null,\"sequence_number\":2,\"message\":\"try later\"}"]
    events `shouldBe` []
    case terminalError of
      Right (R.StreamingError err) -> R.betaResponseErrorEventCode err `shouldBe` Just "server_error"
      other -> expectationFailure ("expected beta terminal error, got " ++ show other)
  it "rejects malformed JSON" $ do
    (_, result) <- run ["data: {\n\n"]
    result `shouldSatisfy` isInvalidEvent
  where
    isInvalidEvent (Left (InvalidEvent _)) = True
    isInvalidEvent _ = False

delta, transcript, completed :: ByteString
delta = T.encodeUtf8 "event: response.output_text.delta\r\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"żółć\"}\r\n\r\n"
transcript = ": comment\n\n" <> delta <> completed
completed = "data: {\"type\":\"response.completed\",\"sequence_number\":9,\ndata: \"response\":"
  <> snapshot "r" ",\"incomplete_details\":null" <> "}\n\n"

functionPart, functionTail :: R.ResponseFunctionCallArgumentsDeltaEvent
functionPart = R.mkResponseFunctionCallArgumentsDeltaEvent "item_fn" 0 10 "{\"city\":"
functionTail = R.mkResponseFunctionCallArgumentsDeltaEvent "item_fn" 0 12 "\"Łódź\"}"

customPart :: R.ResponseCustomToolCallInputDeltaEvent
customPart = R.mkResponseCustomToolCallInputDeltaEvent 11 1 "item_custom" "first line\n"

mcpPart :: R.ResponseMCPCallArgumentsDeltaEvent
mcpPart = R.mkResponseMCPCallArgumentsDeltaEvent 2 "item_mcp" "{}" 13

functionFrame, unknownFrame, multipartToolTranscript :: ByteString
functionFrame = "data: {\"type\":\"response.function_call_arguments.delta\",\r\n"
  <> "data: \"item_id\":\"item_fn\",\"output_index\":0,\"sequence_number\":10,\"delta\":\"{\\\"city\\\":\"}\r\n\r\n"
unknownFrame = "data: {\"type\":\"response.future.done\",\"response\":{\"id\":\"ignored\",\"status\":\"completed\",\"output\":[]}}\n\n"
multipartToolTranscript = functionFrame
  <> "data: {\"type\":\"response.custom_tool_call_input.delta\",\"item_id\":\"item_custom\",\"output_index\":1,\"sequence_number\":11,\"delta\":\"first line\\n\"}\n\n"
  <> T.encodeUtf8 "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"item_fn\",\"output_index\":0,\"sequence_number\":12,\"delta\":\"\\\"Łódź\\\"}\"}\n\n"
  <> "data: {\"type\":\"response.mcp_call_arguments.delta\",\"item_id\":\"item_mcp\",\"output_index\":2,\"sequence_number\":13,\"delta\":\"{}\"}\n\n"

chunks :: [Int] -> ByteString -> [ByteString]
chunks (n:ns) bytes | not (BS.null bytes) = let (x,xs) = BS.splitAt n bytes in x : chunks ns xs
chunks _ _ = []

run :: [ByteString] -> IO ([StreamEvent], Either StreamError Response)
run = runWith readEventStream

runWith :: (IO ByteString -> (event -> IO ()) -> IO (Either StreamError result))
        -> [ByteString] -> IO ([event], Either StreamError result)
runWith reader inputs = do
  source <- newIORef inputs
  events <- newIORef []
  let pull = atomicModifyIORef' source $ \xs -> case xs of
        [] -> ([], BS.empty)
        y:ys -> (ys, y)
  result <- reader pull (\e -> modifyIORef' events (e:))
  observed <- reverse <$> readIORef events
  pure (observed, result)
