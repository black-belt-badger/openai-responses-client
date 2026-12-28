{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Client
  ( Client, newClient, newClientWithManager, createResponse, createDetailed
  , executeResponseRequest
  , streamResponse, retrieveResponseStream, ClientError(..), decodeResponse ) where

import Control.Exception (catch)
import Data.Aeson
import qualified Data.Aeson.KeyMap as KM
import Data.Aeson.Types (parseMaybe)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.Text (Text)
import qualified Data.Text.Encoding as TE
import qualified Data.CaseInsensitive as CI
import Network.HTTP.Client
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Network.HTTP.Types (methodGet, methodPost, methodDelete, urlEncode)
import Network.HTTP.Types.Status (Status, statusCode, statusIsSuccessful)
import OpenAI.Responses (Optional(Present))
import qualified OpenAI.Responses.HTTP as Responses
import OpenAI.Responses.API
import OpenAI.Responses.Stream

data Client = Client Manager ByteString

newClient :: ByteString -> IO Client
newClient key = newClientWithManager <$> newManager tlsManagerSettings <*> pure key

newClientWithManager :: Manager -> ByteString -> Client
newClientWithManager = Client

data ClientError = TransportError | HttpError Int | InvalidResponse String
                 | ApiError Int (Maybe ByteString) (Maybe ServiceError)
                 | StreamFailure StreamError deriving (Eq, Show)

requestFor :: ToJSON a => ByteString -> a -> IO Request
requestFor key payload = do
  base <- baseRequest key
  pure base { method = "POST"
            , requestHeaders = requestHeaders base ++ [("Content-Type", "application/json")]
            , requestBody = RequestBodyLBS (encode payload) }

baseRequest :: ByteString -> IO Request
baseRequest key = do
  base <- parseRequest "https://api.openai.com/v1/responses"
  pure base { requestHeaders = [("Authorization", "Bearer " <> key)]
            , checkResponse = \_ _ -> pure ()
            , redirectCount = 0 }

protect :: IO (Either ClientError a) -> IO (Either ClientError a)
protect action = catch action unavailable
  where
    unavailable :: HttpException -> IO (Either ClientError a)
    unavailable _ = pure (Left TransportError)

createResponse :: Client -> TextRequest -> IO (Either ClientError TextResponse)
createResponse (Client manager key) payload = protect $ do
  req <- requestFor key payload
  res <- httpLbs req manager
  pure (decodeResponse (responseStatus res) (responseBody res))

decodeResponse :: Status -> LBS.ByteString -> Either ClientError TextResponse
decodeResponse status body
  | statusIsSuccessful status = either (Left . InvalidResponse) Right (eitherDecode body)
  | otherwise = Left (HttpError (statusCode status))

createDetailed :: ToJSON a => Client -> a -> IO (Either ClientError OpenAI.Responses.API.Response)
createDetailed (Client manager key) payload = protect $ do
  req <- requestFor key payload
  res <- httpLbs req manager
  pure $ if statusIsSuccessful (responseStatus res)
    then either (Left . InvalidResponse) Right (eitherDecode (responseBody res))
    else Left (serviceError res (responseBody res))

-- | Execute any stable or opt-in beta Responses operation in JSON mode.
-- Retrieve and create requests with streaming enabled need an SSE caller.
executeResponseRequest :: FromJSON result
                       => Client -> Responses.Request result event -> IO (Either ClientError result)
executeResponseRequest (Client manager key) operation
  | expectsStream = pure (Left (InvalidResponse "Expected a JSON Responses operation"))
  | otherwise = protect $ do
      request <- typedRequest key "application/json" parts
      res <- httpLbs request manager
      pure $ if statusIsSuccessful (responseStatus res)
        then either (Left . InvalidResponse) Right (eitherDecode (responseBody res))
        else Left (serviceError res (responseBody res))
  where
    parts = Responses.requestParts operation
    payload = Responses.body parts
    expectsStream = Responses.Scalar "stream" "true" `elem` Responses.query parts
      || case payload of
        Just (Object fields) -> KM.lookup "stream" fields == Just (Bool True)
        _ -> False

typedRequest :: ByteString -> ByteString -> Responses.RequestParts -> IO Request
typedRequest key accept parts = do
  base <- baseRequest key
  let payload = Responses.body parts
      extraHeaders = [(CI.mk (TE.encodeUtf8 name), TE.encodeUtf8 value) | (name, value) <- Responses.headers parts]
      jsonHeaders = [("Content-Type", "application/json") | Just _ <- [payload]]
  pure $ setQueryString (concatMap queryValues (Responses.query parts)) base
    { method = case Responses.method parts of
        Responses.GET -> methodGet
        Responses.POST -> methodPost
        Responses.DELETE -> methodDelete
    , path = BS.intercalate "/" ("/v1" : map encodeSegment (Responses.pathSegments parts))
    , requestHeaders = ("Accept", accept) : jsonHeaders ++ extraHeaders ++ requestHeaders base
    , requestBody = maybe (RequestBodyBS BS.empty) (RequestBodyLBS . encode) payload
    }
  where
    encodeSegment "." = "%2E"
    encodeSegment ".." = "%2E%2E"
    encodeSegment segment = urlEncode True (TE.encodeUtf8 segment)
    queryValues (Responses.Scalar name value) = [(TE.encodeUtf8 name, Just (TE.encodeUtf8 value))]
    queryValues (Responses.ArrayParam name values) =
      [(TE.encodeUtf8 name, Just (TE.encodeUtf8 value)) | value <- values]

streamResponse :: ToJSON a => Client -> a -> (StreamEvent -> IO ()) -> IO (Either ClientError OpenAI.Responses.API.Response)
streamResponse (Client manager key) payload emit = case toJSON payload of
  Object fields -> protect $ do
    req <- requestFor key (Object (KM.insert "stream" (Bool True) fields))
    readResponseStream manager req emit
  _ -> pure (Left (InvalidResponse "Expected a request object"))

-- | Stream an existing response using its ID. To resume, supply the last
-- observed sequence in 'Responses.startingAfter'. The server selects the
-- events strictly after that cursor. Each call makes one retrieval request.
retrieveResponseStream :: Client -> Text -> Responses.RetrieveOptions -> (StreamEvent -> IO ())
                       -> IO (Either ClientError OpenAI.Responses.API.Response)
retrieveResponseStream (Client manager key) rid options emit = protect $ do
  let request = Responses.Retrieve rid options { Responses.stream = Present True }
  req <- typedRequest key "text/event-stream" (Responses.requestParts request)
  readResponseStream manager req emit

readResponseStream :: Manager -> Request -> (StreamEvent -> IO ())
                   -> IO (Either ClientError OpenAI.Responses.API.Response)
readResponseStream manager req emit = withResponse req manager $ \res ->
  if statusIsSuccessful (responseStatus res)
    then either (Left . StreamFailure) Right <$> readEventStream (brRead (responseBody res)) emit
    else do
      body <- LBS.fromChunks <$> brConsume (responseBody res)
      pure (Left (serviceError res body))

serviceError :: Network.HTTP.Client.Response body -> LBS.ByteString -> ClientError
serviceError res body = ApiError (statusCode (responseStatus res))
  (lookup "x-request-id" (responseHeaders res))
  (decode body >>= parseMaybe (withObject "Error envelope" (.: "error")))
