{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Stream
  ( StreamEvent(..), StreamError(..), readEventStream
  , readTypedEventStream, readBetaEventStream
  ) where

import Control.Monad (void)
import Data.Aeson
import qualified Data.Aeson.KeyMap as KM
import Data.Aeson.Types (Parser, parseEither)
import qualified Data.Attoparsec.ByteString as A
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.Text (Text)
import qualified OpenAI.Responses as R
import OpenAI.Responses.API

data StreamEvent
  = TextDelta Text
  | RefusalDelta Text
  | FunctionCallArgumentsDelta R.ResponseFunctionCallArgumentsDeltaEvent
  | CustomToolCallInputDelta R.ResponseCustomToolCallInputDeltaEvent
  | MCPCallArgumentsDelta R.ResponseMCPCallArgumentsDeltaEvent
  | OtherEvent Text
  deriving (Eq, Show)
data StreamError = Interrupted | InvalidEvent String | ServiceEvent ServiceError deriving (Eq, Show)

data Frame event result = End result | Notice event | ErrorFrame ServiceError

-- | Pull bytes until a terminal Responses event. Deltas are provisional.
-- Callbacks follow wire order, including repeated frames.
-- The reader returns an empty chunk at EOF, as http-client's BodyReader does.
readEventStream :: IO ByteString -> (StreamEvent -> IO ()) -> IO (Either StreamError Response)
readEventStream = readFrames legacyEvent

-- | Deliver the pinned stable events in wire order until a validated terminal.
readTypedEventStream :: IO ByteString -> (R.ResponseStreamEvent -> IO ())
                     -> IO (Either StreamError (R.Terminal R.Response R.ResponseErrorEvent))
readTypedEventStream = readFrames (typedFrame R.terminal)

-- | Deliver beta events including their beta-specific fields.
readBetaEventStream :: IO ByteString -> (R.BetaResponseStreamEvent -> IO ())
                    -> IO (Either StreamError (R.Terminal R.BetaResponse R.BetaResponseErrorEvent))
readBetaEventStream = readFrames (typedFrame R.betaTerminal)

typedFrame :: FromJSON event => (event -> Maybe result) -> Value -> Parser (Frame event result)
typedFrame finish value = do
  event <- parseJSON value
  pure (maybe (Notice event) End (finish event))

readFrames :: (Value -> Parser (Frame event result)) -> IO ByteString -> (event -> IO ())
           -> IO (Either StreamError result)
readFrames event readChunk emit = loop (optional (A.string "\xef\xbb\xbf")) [] BS.empty
  where
    optional parser = A.option () (void parser)
    loop prefix fields remaining = do
      line <- A.parseWith readChunk (prefix *> lineParser) remaining
      case line of
        A.Done rest (value, ending) -> do
          -- CR already ended this line. Consume an optional LF only when
          -- reading the next line, after dispatching any completed event.
          let nextPrefix = if ending == 13 then optional (A.word8 10) else pure ()
              next nextFields = loop nextPrefix nextFields rest
          if BS.null value
            then dispatch fields (next [])
            else next (addField value fields)
        _ -> pure (Left Interrupted)
    dispatch [] next = next
    dispatch fields next = case BS.intercalate "\n" (reverse fields) of
      "[DONE]" -> pure (Left Interrupted)
      bytes -> case eitherDecodeStrict' bytes >>= parseEither event of
        Left err -> pure (Left (InvalidEvent err))
        Right (End terminal) -> pure (Right terminal)
        Right (ErrorFrame err) -> pure (Left (ServiceEvent err))
        Right (Notice delta) -> emit delta >> next
    addField line fields = case BS.break (== 58) line of
      ("data", suffix) ->
        let value = BS.drop 1 suffix
        in maybe value id (BS.stripPrefix " " value) : fields
      _ -> fields
    lineParser = (,) <$> A.takeTill (\w -> w == 10 || w == 13) <*> A.anyWord8

legacyEvent :: Value -> Parser (Frame StreamEvent Response)
legacyEvent value = flip (withObject "Responses stream event") value $ \o -> do
  kind <- o .: "type"
  let finish status = do
        -- Validate the complete wire envelope before projecting the legacy
        -- response. The event tag supplies status when the snapshot omits it.
        wire <- parseJSON value
        case R.terminal wire of
          Just (R.Finished _) -> project status o
          Just (R.Partial _) -> project status o
          Just (R.Unsuccessful _) -> project status o
          _ -> fail "Expected a terminal response snapshot"
  case kind of
    "response.completed" -> finish "completed"
    "response.failed" -> finish "failed"
    "response.incomplete" -> finish "incomplete"
    "error" -> do
      err <- parseJSON value
      pure (ErrorFrame (ServiceError (R.responseErrorEventCode err) (R.responseErrorEventMessage err)))
    "response.output_text.delta" -> Notice . TextDelta <$> o .: "delta"
    "response.refusal.delta" -> Notice . RefusalDelta <$> o .: "delta"
    "response.function_call_arguments.delta" ->
      Notice . FunctionCallArgumentsDelta <$> parseJSON value
    "response.custom_tool_call_input.delta" ->
      Notice . CustomToolCallInputDelta <$> parseJSON value
    "response.mcp_call_arguments.delta" ->
      Notice . MCPCallArgumentsDelta <$> parseJSON value
    _ -> pure (Notice (OtherEvent kind))
  where
    project status envelope = do
      snapshot <- envelope .: "response"
      End <$> parseJSON (Object (KM.insert "status" (String status) snapshot))
