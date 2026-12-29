{-# LANGUAGE OverloadedStrings #-}

module WebSocketSpec (spec) where

import Control.Concurrent (forkFinally, killThread)
import Control.Concurrent.MVar (MVar, newEmptyMVar, putMVar, takeMVar)
import Control.Exception (AsyncException(ThreadKilled), bracket, fromException, throwIO, try)
import Data.Aeson (Value, eitherDecode)
import qualified Data.ByteString.Lazy as LBS
import Data.Text (Text)
import qualified Network.Connection as Transport
import qualified Network.Socket as TCP
import qualified Network.WebSockets as WS
import qualified OpenAI.Responses as R
import OpenAI.Responses.WebSocket
import System.IO.Error (eofErrorType, mkIOError)
import qualified Network.Socket.ByteString as Net
import System.Timeout (timeout)
import Test.Hspec (Expectation, Spec, describe, expectationFailure, it, shouldThrow, shouldBe, shouldReturn, shouldSatisfy)

spec :: Spec
spec = describe "stable Responses WebSocket over loopback" $ do
  it "continues on the same socket and lane with the response ID and function result" $
    withPeer continuationPeer $ \socket -> do
      sendResponseEvent socket firstCommand `shouldReturn` Right ()
      first <- expectFinished socket
      R.responseId first `shouldBe` "resp_A"
      case R.responseOutput first of
        [R.OutputItemFunctionCall call] -> do
          R.functionToolCallName call `shouldBe` "lookup"
          let continuation = (R.socketContinueFunction first call "09:00")
                { R.responsesClientEventResponseCreateStreamId = R.Present "lane.1" }
          sendResponseEvent socket (R.ClientCreate continuation) `shouldReturn` Right ()
          final <- expectFinished socket
          R.responseId final `shouldBe` "resp_D"
        other -> expectationFailure ("expected exactly one function call, got " ++ show other)
  it "delivers a typed server error with its lane and allows a corrected turn" $
    withPeer errorPeer $ \socket -> do
      sendResponseEvent socket errorCommand `shouldReturn` Right ()
      result <- receiveResponseEvent socket
      case result of
        Right (R.ServerError event) -> do
          R.responseWsErrorStatus event `shouldBe` R.Present 400
          R.responseWsErrorStreamId event `shouldBe` R.Present "lane.1"
          let problem = R.responseWsErrorError event
          R.responseWsErrorErrorCode problem `shouldBe` Just "previous_response_not_found"
          R.responseWsErrorErrorMessage problem `shouldBe` "Previous response not found."
        other -> expectationFailure ("expected a typed error, got " ++ show other)
      sendResponseEvent socket correctedCommand `shouldReturn` Right ()
      final <- expectFinished socket
      R.responseId final `shouldBe` "resp_D"
  it "reports abrupt close after a delta without delivering a terminal response" $
    withPeer interruptedPeer $ \socket -> do
      sendResponseEvent socket firstCommand `shouldReturn` Right ()
      result <- receiveResponseEvent socket
      case result of
        Right (R.ServerStream event) -> do
          R.socketStreamId event `shouldBe` R.Present "lane.1"
          case R.socketPayload event of
            R.SocketOutputTextDelta delta -> R.responseTextDeltaEventDelta delta `shouldBe` "provisional"
            other -> expectationFailure ("expected a text delta, got " ++ show other)
          R.terminal (R.asStreamEvent (R.socketPayload event)) `shouldBe` Nothing
        other -> expectationFailure ("expected a stream event, got " ++ show other)
      receiveResponseEvent socket `shouldReturn` Left SocketInterrupted
  it "preserves a peer close code separately from abrupt EOF" $
    withPeer closePeer $ \socket -> do
      sendResponseEvent socket firstCommand `shouldReturn` Right ()
      receiveResponseEvent socket `shouldReturn` Left (SocketClosed 1000 "finished")
  it "rejects malformed JSON and binary messages as invalid events" $
    withPeer invalidPeer $ \socket -> do
      sendResponseEvent socket firstCommand `shouldReturn` Right ()
      receiveResponseEvent socket >>= (`shouldSatisfy` isInvalid)
      receiveResponseEvent socket `shouldReturn` Left (InvalidSocketMessage "Expected a WebSocket text message")
  describe "managed lifetime" $ do
    let callerFailure problem = withManagedPeer disconnected $ \connect ->
          shouldThrow (withResponsesWebSocketUsing connect "fixture-key" (\_ -> throwIO problem))
            (== problem)
    it "preserves the caller's output exception and releases the connection" $
      callerFailure (userError "caller sink")
    it "preserves the caller's EOF exception and releases the connection" $
      callerFailure (mkIOError eofErrorType "caller source" Nothing Nothing)
    it "propagates cancellation and releases the connection" $
      withManagedPeer disconnected $ \connect -> do
        entered <- newEmptyMVar
        wait <- newEmptyMVar :: IO (MVar ())
        finished <- newEmptyMVar
        let session = withResponsesWebSocketUsing connect "fixture-key" $ \_ ->
              putMVar entered () >> takeMVar wait
        bracket (forkFinally session (putMVar finished)) killThread $ \worker -> do
          takeMVar entered
          killThread worker
          result <- takeMVar finished
          case result of
            Left ex -> fromException ex `shouldBe` Just ThreadKilled
            Right _ -> expectationFailure "cancelled session returned"
    it "returns the action result, sends a Close frame and releases the TCP connection" $
      withListener (\sock -> do
        pending <- WS.makePendingConnection sock WS.defaultConnectionOptions
        WS.acceptRequest pending >>= expectClose
        Net.recv sock 1 `shouldReturn` "") $ \connect ->
          withResponsesWebSocketUsing connect "fixture-key" (\_ -> pure (42 :: Int))
            `shouldReturn` Right 42
    it "reports a rejected upgrade and releases the connection" $
      withListener (\sock -> do
        pending <- WS.makePendingConnection sock WS.defaultConnectionOptions
        WS.rejectRequest pending "rejected"
        Net.recv sock 1 `shouldReturn` "") $ \connect ->
          withResponsesWebSocketUsing connect "fixture-key" (\_ -> expectationFailure "unexpected upgrade")
            `shouldReturn` Left SocketHandshakeFailed
    it "reports a refused TCP connection as a transport failure" $
      bracket (TCP.socket TCP.AF_INET TCP.Stream TCP.defaultProtocol) TCP.close $ \reserved -> do
        TCP.bind reserved (TCP.SockAddrInet 0 (TCP.tupleToHostAddress (127,0,0,1)))
        port <- TCP.socketPort reserved
        timeout 5000000 (withResponsesWebSocketUsing (connectLocal port) "fixture-key" (\_ -> pure ()))
          `shouldReturn` Just (Left SocketTransportFailed)
  where
    isInvalid (Left (InvalidSocketMessage _)) = True
    isInvalid _ = False

continuationPeer :: WS.Connection -> IO ()
continuationPeer socket = do
  expectCommand socket firstWire
  WS.sendTextData socket (terminalWire "1" "resp_A" functionOutput)
  expectCommand socket continuationWire
  WS.sendTextData socket (terminalWire "2" "resp_D" "[]")
  expectClose socket

errorPeer :: WS.Connection -> IO ()
errorPeer socket = do
  expectCommand socket errorRequest
  WS.sendTextData socket errorWire
  expectCommand socket correctedWire
  WS.sendTextData socket (terminalWire "2" "resp_D" "[]")
  expectClose socket

interruptedPeer :: WS.Connection -> IO ()
interruptedPeer socket = do
  expectCommand socket firstWire
  WS.sendTextData socket deltaWire
  -- Return without a Close frame, so the loopback transport drops the socket.

closePeer :: WS.Connection -> IO ()
closePeer socket = do
  expectCommand socket firstWire
  WS.sendCloseCode socket 1000 ("finished" :: LBS.ByteString)

invalidPeer :: WS.Connection -> IO ()
invalidPeer socket = do
  expectCommand socket firstWire
  WS.sendTextData socket ("{" :: LBS.ByteString)
  WS.sendBinaryData socket ("{}" :: LBS.ByteString)
  expectClose socket

expectCommand :: WS.Connection -> LBS.ByteString -> Expectation
expectCommand socket expected = do
  actual <- WS.receiveData socket
  wanted <- either fail pure (eitherDecode expected :: Either String Value)
  eitherDecode actual `shouldBe` Right wanted

expectClose :: WS.Connection -> Expectation
expectClose socket = do
  result <- try (WS.receiveData socket :: IO LBS.ByteString)
  case result of
    Left (WS.CloseRequest 1000 _) -> pure ()
    other -> expectationFailure ("expected normal close after the last turn, got " ++ show other)

expectFinished :: ResponsesSocket -> IO R.Response
expectFinished socket = do
  result <- receiveResponseEvent socket
  case result of
    Right (R.ServerStream stream) -> do
      R.socketStreamId stream `shouldBe` R.Present "lane.1"
      case R.terminal (R.asStreamEvent (R.socketPayload stream)) of
        Just (R.Finished response) -> pure response
        other -> fail ("expected completed response, got " ++ show other)
    other -> fail ("expected stream event, got " ++ show other)

withPeer :: (WS.Connection -> IO ()) -> (ResponsesSocket -> IO ()) -> Expectation
withPeer server client = withManagedPeer server $ \connect ->
  withResponsesWebSocketUsing connect "fixture-key" client `shouldReturn` Right ()

disconnected :: WS.Connection -> Expectation
disconnected socket =
  shouldThrow (WS.receiveData socket :: IO LBS.ByteString) (== WS.ConnectionClosed)

withManagedPeer :: (WS.Connection -> IO ()) -> (IO Transport.Connection -> Expectation) -> Expectation
withManagedPeer server = withListener $ \sock -> do
  pending <- WS.makePendingConnection sock WS.defaultConnectionOptions
  let request = WS.pendingRequest pending
  WS.requestPath request `shouldBe` "/v1/responses"
  lookup "Host" (WS.requestHeaders request) `shouldBe` Just "api.openai.com"
  lookup "Authorization" (WS.requestHeaders request) `shouldBe` Just "Bearer fixture-key"
  WS.acceptRequest pending >>= server

connectLocal :: TCP.PortNumber -> IO Transport.Connection
connectLocal port = do
  context <- Transport.initConnectionContext
  Transport.connectTo context (Transport.ConnectionParams "127.0.0.1" port Nothing Nothing)

withListener :: (TCP.Socket -> IO ()) -> (IO Transport.Connection -> Expectation) -> Expectation
withListener server client = do
  completed <- timeout 5000000 $
    bracket (WS.makeListenSocket "127.0.0.1" 0) TCP.close $ \listener -> do
      port <- TCP.socketPort listener
      finished <- newEmptyMVar
      let peer = bracket (fst <$> TCP.accept listener) TCP.close server
      bracket (forkFinally peer (putMVar finished)) killThread $ \_ -> do
        client (connectLocal port)
        takeMVar finished >>= either (expectationFailure . show) pure
  completed `shouldBe` Just ()

firstCommand, errorCommand, correctedCommand :: R.ResponsesClientEvent
firstCommand = R.ClientCreate ((laneCommand "Look up the opening time")
  { R.responsesClientEventResponseCreateTools = R.Present [R.RequestToolFunction tool] })
  where
    tool = (R.mkFunctionTool "lookup" (Just mempty))
      { R.functionToolStrict = R.Present (Just False) }
errorCommand = R.ClientCreate ((laneCommand "Continue")
  { R.responsesClientEventResponseCreatePreviousResponseId = R.Present (Just "resp_missing") })
correctedCommand = R.ClientCreate (laneCommand "Start again")

laneCommand :: Text -> R.ResponsesClientEventResponseCreate
laneCommand input = (R.socketCreate "fixture-model" (R.ResponsesWebSocketInputText input))
  { R.responsesClientEventResponseCreateStreamId = R.Present "lane.1" }

firstWire, continuationWire, errorRequest, correctedWire :: LBS.ByteString
firstWire = "{\"type\":\"response.create\",\"model\":\"fixture-model\",\"stream_id\":\"lane.1\",\"input\":\"Look up the opening time\","
  <> "\"tools\":[{\"type\":\"function\",\"name\":\"lookup\",\"parameters\":{},\"strict\":false}]}"
continuationWire = "{\"type\":\"response.create\",\"model\":\"fixture-model\",\"stream_id\":\"lane.1\","
  <> "\"previous_response_id\":\"resp_A\",\"input\":[{\"type\":\"function_call_output\",\"call_id\":\"call_C\",\"output\":\"09:00\"}]}"
errorRequest = "{\"type\":\"response.create\",\"model\":\"fixture-model\",\"stream_id\":\"lane.1\","
  <> "\"previous_response_id\":\"resp_missing\",\"input\":\"Continue\"}"
correctedWire = "{\"type\":\"response.create\",\"model\":\"fixture-model\",\"stream_id\":\"lane.1\",\"input\":\"Start again\"}"

terminalWire :: LBS.ByteString -> LBS.ByteString -> LBS.ByteString -> LBS.ByteString
terminalWire sequenceNumber rid output =
  "{\"type\":\"response.completed\",\"stream_id\":\"lane.1\",\"sequence_number\":" <> sequenceNumber
  <> ",\"response\":{\"object\":\"response\",\"id\":\"" <> rid <> "\",\"status\":\"completed\",\"created_at\":1,"
  <> "\"access_programs\":null,\"metadata\":{},\"error\":null,\"incomplete_details\":null,\"instructions\":null,"
  <> "\"temperature\":1,\"top_p\":1,\"tools\":[],\"tool_choice\":\"auto\",\"model\":\"fixture-model\","
  <> "\"parallel_tool_calls\":false,\"output\":" <> output <> "}}"

functionOutput, errorWire, deltaWire :: LBS.ByteString
functionOutput = "[{\"type\":\"function_call\",\"id\":\"item_B\",\"call_id\":\"call_C\",\"name\":\"lookup\",\"arguments\":\"{}\"}]"
errorWire = "{\"type\":\"error\",\"status\":400,\"stream_id\":\"lane.1\",\"error\":{\"type\":\"invalid_request_error\","
  <> "\"code\":\"previous_response_not_found\",\"message\":\"Previous response not found.\"}}"
deltaWire = "{\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"stream_id\":\"lane.1\","
  <> "\"item_id\":\"item_text\",\"output_index\":0,\"content_index\":0,\"delta\":\"provisional\",\"logprobs\":[]}"
