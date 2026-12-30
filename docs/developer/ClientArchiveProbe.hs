{-# LANGUAGE OverloadedStrings #-}

module Main (main, receiveServerEvent) where

import Control.Monad (unless)
import Network.HTTP.Types.Status (status200)
import OpenAI.Responses (ResponsesServerEvent)
import OpenAI.Responses.API (TextResponse(..))
import OpenAI.Responses.Client (decodeResponse)
import OpenAI.Responses.Stream (StreamError(Interrupted), readTypedEventStream)
import OpenAI.Responses.WebSocket (ResponsesSocket, SocketError, receiveResponseEvent)

-- Compile the public socket signature against the separately packaged API.
receiveServerEvent :: ResponsesSocket -> IO (Either SocketError ResponsesServerEvent)
receiveServerEvent = receiveResponseEvent

main :: IO ()
main = do
  let response = "{\"id\":\"resp_archive\",\"output\":[]}"
  unless (decodeResponse status200 response == Right (TextResponse "resp_archive" [])) $
    fail "Unexpected response projection from the Client archive"
  result <- readTypedEventStream (pure "") (const (pure ()))
  case result of
    Left Interrupted -> putStrLn "Client archive imports passed"
    _ -> fail "Expected interruption on an empty typed stream"
