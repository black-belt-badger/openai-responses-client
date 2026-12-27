{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Client
  ( Client, newClient, newClientWithManager, createResponse, createDetailed
  , streamResponse, ClientError(..), decodeResponse ) where

import Control.Exception (catch)
import Data.Aeson
import qualified Data.Aeson.KeyMap as KM
import Data.Aeson.Types (parseMaybe)
import Data.ByteString (ByteString)
import qualified Data.ByteString.Lazy as LBS
import Network.HTTP.Client
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Network.HTTP.Types.Status (Status, statusCode, statusIsSuccessful)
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
  base <- parseRequest "https://api.openai.com/v1/responses"
  pure base { method = "POST"
            , requestHeaders = [("Authorization", "Bearer " <> key), ("Content-Type", "application/json")]
            , requestBody = RequestBodyLBS (encode payload)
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

streamResponse :: ToJSON a => Client -> a -> (StreamEvent -> IO ()) -> IO (Either ClientError OpenAI.Responses.API.Response)
streamResponse (Client manager key) payload emit = case toJSON payload of
  Object fields -> protect $ do
    req <- requestFor key (Object (KM.insert "stream" (Bool True) fields))
    withResponse req manager $ \res ->
      if statusIsSuccessful (responseStatus res)
        then either (Left . StreamFailure) Right <$> readEventStream (brRead (responseBody res)) emit
        else do
          body <- LBS.fromChunks <$> brConsume (responseBody res)
          pure (Left (serviceError res body))
  _ -> pure (Left (InvalidResponse "Expected a request object"))

serviceError :: Network.HTTP.Client.Response body -> LBS.ByteString -> ClientError
serviceError res body = ApiError (statusCode (responseStatus res))
  (lookup "x-request-id" (responseHeaders res))
  (decode body >>= parseMaybe (withObject "Error envelope" (.: "error")))
