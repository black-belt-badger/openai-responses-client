{-# LANGUAGE OverloadedStrings #-}
module StreamSpec (spec) where

import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.IORef
import qualified Data.Text.Encoding as T
import OpenAI.Responses.API
import OpenAI.Responses.Stream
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
  it "keeps partial text provisional after disconnect" $
    run [delta] `shouldReturn` ([TextDelta "żółć"], Left Interrupted)
  it "handles an incomplete terminal" $
    run ["data: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"r\",\"status\":\"incomplete\",\"output\":[]}}\n\n"]
      `shouldReturn` ([], Right (Response "r" (Incomplete Nothing) []))
  it "retains a service error event" $
    run ["data: {\"type\":\"error\",\"code\":\"server_error\",\"message\":\"try later\"}\n\n"]
      `shouldReturn` ([], Left (ServiceEvent (ServiceError (Just "server_error") "try later")))
  it "delivers refusal deltas before a failed terminal response" $
    run ["data: {\"type\":\"response.refusal.delta\",\"delta\":\"declined\"}\n\n",
         "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"r\",\"status\":\"failed\",\"output\":[]}}\n\n"]
      `shouldReturn` ([RefusalDelta "declined"], Right (Response "r" (Failed Nothing) []))
  it "rejects malformed JSON" $ do
    (_, result) <- run ["data: {\n\n"]
    result `shouldSatisfy` (\r -> case r of Left (InvalidEvent _) -> True; _ -> False)

delta, transcript :: ByteString
delta = T.encodeUtf8 "event: response.output_text.delta\r\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"żółć\"}\r\n\r\n"
transcript = ": comment\n\n" <> delta <> "data: {\"type\":\"response.completed\",\ndata: \"response\":{\"id\":\"r\",\"status\":\"completed\",\"output\":[]}}\n\n"

chunks :: [Int] -> ByteString -> [ByteString]
chunks (n:ns) bytes | not (BS.null bytes) = let (x,xs) = BS.splitAt n bytes in x : chunks ns xs
chunks _ _ = []

run :: [ByteString] -> IO ([StreamEvent], Either StreamError Response)
run inputs = do
  source <- newIORef inputs
  events <- newIORef []
  let pull = atomicModifyIORef' source $ \xs -> case xs of
        [] -> ([], BS.empty)
        y:ys -> (ys, y)
  result <- readEventStream pull (\e -> modifyIORef' events (e:))
  observed <- reverse <$> readIORef events
  pure (observed, result)
