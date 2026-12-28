{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Stream
  ( StreamEvent(..), StreamError(..), readEventStream ) where

import Control.Applicative ((<|>))
import Data.Aeson
import Data.Aeson.Types (parseEither)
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

data Frame = End Response | Notice StreamEvent | ErrorFrame ServiceError

-- | Pull bytes until a terminal Responses event. Deltas are provisional.
-- Callbacks follow wire order, including repeated frames.
-- The reader returns an empty chunk at EOF, as http-client's BodyReader does.
readEventStream :: IO ByteString -> (StreamEvent -> IO ()) -> IO (Either StreamError Response)
readEventStream readChunk emit = loop [] BS.empty
  where
    loop fields remaining = do
      line <- A.parseWith readChunk lineParser remaining
      case line of
        A.Done rest value
          | BS.null value -> dispatch fields rest
          | otherwise -> loop (addField value fields) rest
        _ -> pure (Left Interrupted)
    dispatch [] rest = loop [] rest
    dispatch fields rest = case BS.intercalate "\n" (reverse fields) of
      "[DONE]" -> pure (Left Interrupted)
      bytes -> case eitherDecodeStrict' bytes >>= parseEither event of
        Left err -> pure (Left (InvalidEvent err))
        Right (End terminal) -> pure (Right terminal)
        Right (ErrorFrame err) -> pure (Left (ServiceEvent err))
        Right (Notice delta) -> emit delta >> loop [] rest
    addField line fields = case BS.break (== 58) line of
      ("data", suffix) ->
        let value = BS.drop 1 suffix
        in maybe value id (BS.stripPrefix " " value) : fields
      _ -> fields
    lineParser = A.takeTill (\w -> w == 10 || w == 13)
      <* (A.word8 10 <|> (A.word8 13 <* A.option () (() <$ A.word8 10)))
    event = withObject "Responses stream event" $ \o -> do
      kind <- o .: "type"
      let finish predicate = do
            response <- o .: "response"
            if predicate (outcome response)
              then pure (End response)
              else fail "Terminal event and response status disagree"
      case kind of
        "response.completed" -> finish (== Completed)
        "response.failed" -> finish (\s -> case s of Failed _ -> True; _ -> False)
        "response.incomplete" -> finish (\s -> case s of Incomplete _ -> True; _ -> False)
        "error" -> ErrorFrame <$> parseJSON (Object o)
        "response.output_text.delta" -> Notice . TextDelta <$> o .: "delta"
        "response.refusal.delta" -> Notice . RefusalDelta <$> o .: "delta"
        "response.function_call_arguments.delta" ->
          Notice . FunctionCallArgumentsDelta <$> parseJSON (Object o)
        "response.custom_tool_call_input.delta" ->
          Notice . CustomToolCallInputDelta <$> parseJSON (Object o)
        "response.mcp_call_arguments.delta" ->
          Notice . MCPCallArgumentsDelta <$> parseJSON (Object o)
        _ -> pure (Notice (OtherEvent kind))
