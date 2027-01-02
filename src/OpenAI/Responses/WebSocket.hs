{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | A Responses WebSocket session. Callers own turn ordering and lane
-- routing. An interrupted exchange is never submitted again by this module.
module OpenAI.Responses.WebSocket
  ( ResponsesSocket, SocketError(..)
  , withResponsesWebSocket, withResponsesWebSocketUsing, withResponsesWebSocketOn
  , withMultiAgentResponsesWebSocket, withMultiAgentResponsesWebSocketUsing
  , sendResponseEvent, receiveResponseEvent
  , sendBetaResponseEvent, receiveBetaResponseEvent
  ) where

import Control.Exception (Handler(..), IOException, SomeException, catches, mask, onException, try)
import Data.Aeson (FromJSON, ToJSON, eitherDecode, encode)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.Word (Word16)
import qualified Network.Connection as Transport
import qualified Network.TLS as TLS
import qualified Network.WebSockets as WS
import qualified Network.WebSockets.Stream as Wire
import qualified OpenAI.Responses as R
import OpenAI.Responses.Internal.Redaction
import System.IO.Error (isEOFError)

data ResponsesSocket = ResponsesSocket WS.Connection ByteString

data SocketError
  = SocketHandshakeFailed
  | SocketTransportFailed
  | SocketInterrupted
  | SocketClosed Word16 LBS.ByteString
  | InvalidSocketMessage String
  deriving (Eq, Show)

-- | Connect to the OpenAI Responses endpoint with certificate validation and
-- SNI. The TLS transport is closed when the session action exits.
withResponsesWebSocket :: ByteString -> (ResponsesSocket -> IO a) -> IO (Either SocketError a)
withResponsesWebSocket = withResponsesWebSocketUsing connectResponses

-- | Opt in to the Responses multi-agent beta on the fixed TLS endpoint.
-- Use the beta event operations for the session's commands and events.
withMultiAgentResponsesWebSocket :: ByteString -> (ResponsesSocket -> IO a) -> IO (Either SocketError a)
withMultiAgentResponsesWebSocket = withMultiAgentResponsesWebSocketUsing connectResponses

connectResponses :: IO Transport.Connection
connectResponses = do
  context <- Transport.initConnectionContext
  Transport.connectTo context params
  where
    params = Transport.ConnectionParams
      { Transport.connectionHostname = "api.openai.com"
      , Transport.connectionPort = 443
      , Transport.connectionUseSecure = Just (Transport.TLSSettingsSimple False False True TLS.defaultSupported)
      , Transport.connectionUseSocks = Nothing
      }

data UpgradeMode = Stable | MultiAgent

-- | Acquire a trusted transport for a managed session. The client sends the
-- bearer key on this connection and owns its lifetime after acquisition.
withResponsesWebSocketUsing :: IO Transport.Connection -> ByteString -> (ResponsesSocket -> IO a)
                            -> IO (Either SocketError a)
withResponsesWebSocketUsing = withManagedWebSocket Stable

-- | Opt in to the multi-agent beta over a caller-trusted transport. The
-- client sends the bearer key on this connection and owns it after acquisition.
withMultiAgentResponsesWebSocketUsing :: IO Transport.Connection -> ByteString -> (ResponsesSocket -> IO a)
                                      -> IO (Either SocketError a)
withMultiAgentResponsesWebSocketUsing = withManagedWebSocket MultiAgent

withManagedWebSocket :: UpgradeMode -> IO Transport.Connection -> ByteString -> (ResponsesSocket -> IO a)
                     -> IO (Either SocketError a)
withManagedWebSocket mode connect key action = mask $ \restore -> do
  opened <- socketIO key connect
  case opened of
    Left err -> pure (Left err)
    Right connection -> do
      let close = Transport.connectionClose connection
      -- Keep the caller's exception primary if closing also fails.
      result <- onException (restore (withWebSocketOn mode connection key action))
                            (try close :: IO (Either SomeException ()))
      closed <- socketIO key close
      pure (result <* closed)

-- | Use an already connected transport. The caller owns its security and
-- lifetime. The upgrade retains the Responses path, host and bearer header.
withResponsesWebSocketOn :: Transport.Connection -> ByteString -> (ResponsesSocket -> IO a)
                         -> IO (Either SocketError a)
withResponsesWebSocketOn = withWebSocketOn Stable

withWebSocketOn :: UpgradeMode -> Transport.Connection -> ByteString -> (ResponsesSocket -> IO a)
                -> IO (Either SocketError a)
withWebSocketOn mode connection key action = do
  opened <- socketIO key $ do
    stream <- Wire.makeStream readChunk writeChunk
    WS.newClientConnection stream "api.openai.com" "/v1/responses" options
      (("Authorization", "Bearer " <> key) : betaHeaders)
  case opened of
    Left err -> pure (Left err)
    Right socket -> do
      result <- action (ResponsesSocket socket key)
      _ <- socketIO key (WS.sendClose socket ("" :: ByteString))
      pure (Right result)
  where
    betaHeaders = case mode of
      Stable -> []
      MultiAgent -> [("OpenAI-Beta", "responses_multi_agent=v1")]
    readChunk = do
      bytes <- Transport.connectionGetChunk connection
      pure (if BS.null bytes then Nothing else Just bytes)
    writeChunk = maybe (pure ()) (Transport.connectionPut connection . LBS.toStrict)
    options = WS.defaultConnectionOptions { WS.connectionStrictUnicode = True }

sendResponseEvent :: ResponsesSocket -> R.ResponsesClientEvent -> IO (Either SocketError ())
sendResponseEvent socket event = sendEvent socket isAppend event
  where
    isAppend = case event of
      R.ClientContentPartBufferAppend _ -> True
      _ -> False

-- | Send a beta command, including a tool-result injection, on the Responses socket.
sendBetaResponseEvent :: ResponsesSocket -> R.BetaResponsesClientEvent -> IO (Either SocketError ())
sendBetaResponseEvent socket event = sendEvent socket isAppend event
  where
    isAppend = case event of
      R.BetaClientContentPartBufferAppend _ -> True
      _ -> False

sendEvent :: ToJSON event => ResponsesSocket -> Bool -> event -> IO (Either SocketError ())
sendEvent (ResponsesSocket connection key) isAppend event
  | isAppend
  , not (LBS.null (LBS.drop (512 * 1024) payload)) =
      pure (Left (InvalidSocketMessage "Encoded content_part_buffer.append exceeds 512 KiB"))
  | otherwise = socketIO key (WS.sendTextData connection payload)
  where
    payload = encode event

-- | Protocol errors from the server arrive as typed @ServerError@ events
-- from @OpenAI.Responses.Types@.
-- A closed connection cannot produce a response or terminal event.
receiveResponseEvent :: ResponsesSocket -> IO (Either SocketError R.ResponsesServerEvent)
receiveResponseEvent socket@(ResponsesSocket _ key) = fmap (fmap clean) (receiveEvent socket)
  where
    clean (R.ServerStream (R.ResponsesWebSocketStreamEvent lane (R.SocketFailed event))) =
      R.ServerStream (R.ResponsesWebSocketStreamEvent (mapOptional (message key) lane)
                      (R.SocketFailed (redactFailedEvent key event)))
    clean (R.ServerError err) = R.ServerError (redactSocketError key err)
    clean event = event

-- | Decode beta acknowledgements and stream events using the pinned beta schema.
receiveBetaResponseEvent :: ResponsesSocket -> IO (Either SocketError R.BetaResponsesServerEvent)
receiveBetaResponseEvent socket@(ResponsesSocket _ key) = fmap (fmap clean) (receiveEvent socket)
  where
    clean (R.BetaServerStream (R.BetaResponsesWebSocketStreamEvent lane (R.BetaSocketFailed event))) =
      R.BetaServerStream (R.BetaResponsesWebSocketStreamEvent (mapOptional (message key) lane)
                          (R.BetaSocketFailed (redactBetaFailedEvent key event)))
    clean (R.BetaServerInjectFailed event) = R.BetaServerInjectFailed (redactInjectFailed key event)
    clean (R.BetaServerError err) = R.BetaServerError (redactBetaSocketError key err)
    clean event = event

receiveEvent :: FromJSON event => ResponsesSocket -> IO (Either SocketError event)
receiveEvent (ResponsesSocket connection key) = do
  result <- socketIO key (WS.receiveDataMessage connection)
  pure $ result >>= \frame -> case frame of
    WS.Text bytes _ -> either (Left . InvalidSocketMessage) Right (eitherDecode bytes)
    WS.Binary _ -> Left (InvalidSocketMessage "Expected a WebSocket text message")

socketIO :: ByteString -> IO a -> IO (Either SocketError a)
socketIO key action = (Right <$> action) `catches`
  [ Handler handleConnection
  , Handler (\(_ :: WS.HandshakeException) -> pure (Left SocketHandshakeFailed))
  , Handler (\(_ :: TLS.TLSException) -> pure (Left SocketTransportFailed))
  , Handler (\(_ :: Transport.HostCannotConnect) -> pure (Left SocketTransportFailed))
  , Handler (\(_ :: Transport.HostNotResolved) -> pure (Left SocketTransportFailed))
  , Handler handleIO
  ]
  where
    handleConnection err = pure . Left $ case err of
      WS.ConnectionClosed -> SocketInterrupted
      WS.CloseRequest code reason
        | safeBytes key (LBS.toStrict reason) -> SocketClosed code reason
        | otherwise -> SocketClosed code LBS.empty
      WS.ParseException reason -> InvalidSocketMessage reason
      WS.UnicodeException reason -> InvalidSocketMessage reason
    handleIO :: IOException -> IO (Either SocketError a)
    handleIO err = pure (Left (if isEOFError err then SocketInterrupted else SocketTransportFailed))
