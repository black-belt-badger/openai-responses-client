{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Client
  ( Client, newClient, newClientWithManager, createResponse, ClientError(..), decodeResponse ) where

import Control.Exception (try)
import Data.Aeson (eitherDecode, encode)
import Data.ByteString (ByteString)
import qualified Data.ByteString.Lazy as LBS
import Network.HTTP.Client
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Network.HTTP.Types.Status (Status, statusCode, statusIsSuccessful)
import OpenAI.Responses.API

data Client = Client Manager ByteString

newClient :: ByteString -> IO Client
newClient key = newClientWithManager <$> newManager tlsManagerSettings <*> pure key

-- | Reuse a caller-owned HTTP manager (for example, a shared TLS pool).
newClientWithManager :: Manager -> ByteString -> Client
newClientWithManager = Client

data ClientError = TransportError | HttpError Int | InvalidResponse String
  deriving (Eq, Show)

createResponse :: Client -> TextRequest -> IO (Either ClientError TextResponse)
createResponse (Client manager key) payload = do
  base <- parseRequest "https://api.openai.com/v1/responses"
  let req = base
        { method = "POST"
        , requestHeaders = [("Authorization", "Bearer " <> key), ("Content-Type", "application/json")]
        , requestBody = RequestBodyLBS (encode payload)
        , checkResponse = \_ _ -> pure ()
        , redirectCount = 0
        }
  result <- try (httpLbs req manager)
  pure $ case result of
    Left err -> transportError err
    Right res -> decodeResponse (responseStatus res) (responseBody res)
  where
    -- An HttpException can contain the authenticated request.
    transportError :: HttpException -> Either ClientError TextResponse
    transportError _ = Left TransportError

decodeResponse :: Status -> LBS.ByteString -> Either ClientError TextResponse
decodeResponse status body
  | statusIsSuccessful status = either (Left . InvalidResponse) Right (eitherDecode body)
  | otherwise = Left (HttpError (statusCode status))
