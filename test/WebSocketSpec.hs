{-# LANGUAGE OverloadedStrings #-}

module WebSocketSpec (spec) where

import Control.Concurrent (forkFinally, killThread)
import Control.Concurrent.MVar (MVar, newEmptyMVar, putMVar, takeMVar)
import Control.Exception (AsyncException(ThreadKilled), bracket, fromException, throwIO, try)
import Control.Monad (forM_, replicateM)
import Data.Aeson (Value(Object), eitherDecode, encode, object, (.=), toJSON)
import qualified Data.Aeson.KeyMap as KM
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.List (isInfixOf)
import Data.List.NonEmpty (NonEmpty((:|)))
import Data.Text (Text)
import qualified Data.Text as T
import qualified Network.Connection as Transport
import qualified Network.Socket as TCP
import qualified Network.WebSockets as WS
import qualified OpenAI.Responses as R
import OpenAI.Responses.WebSocket
import SseFixture (snapshot, spawnItem, provenanceEvents, provenanceEvent, expectProvenance)
import System.IO.Error (eofErrorType, mkIOError)
import qualified Network.Socket.ByteString as Net
import System.Timeout (timeout)
import Test.Hspec (Expectation, Spec, describe, expectationFailure, it, shouldThrow, shouldBe, shouldReturn, shouldSatisfy)

spec :: Spec
spec = describe "Responses WebSocket over loopback" $ do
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
  forM_ [("stable", withPeer, fmap (fmap toJSON) . receiveResponseEvent),
         ("beta", withPeer, fmap (fmap toJSON) . receiveBetaResponseEvent),
         ("multi-agent", withMultiAgentPeer, fmap (fmap toJSON) . receiveBetaResponseEvent)] $ \(label, runPeer, receive) ->
    forM_ [("safe reason", "policy violation", "policy violation"),
           ("reflected bearer", "denied Bearer fixture-key here", "")] $ \(scenario, reason, expected) ->
      it (label ++ " preserves provisional output and the close code with a " ++ scenario) $ do
        let peer socket = WS.sendTextData socket deltaWire >> WS.sendCloseCode socket 1008 (reason :: LBS.ByteString)
        runPeer peer $ \socket -> do
          event <- receive socket
          expectedDelta <- either fail pure (eitherDecode deltaWire)
          event `shouldBe` Right expectedDelta
          receive socket `shouldReturn` Left (SocketClosed 1008 expected)
  forM_ [("stable", withPeer, fmap (fmap toJSON) . receiveResponseEvent),
         ("beta", withPeer, fmap (fmap toJSON) . receiveBetaResponseEvent),
         ("multi-agent", withMultiAgentPeer, fmap (fmap toJSON) . receiveBetaResponseEvent)] $ \(label, runPeer, receive) ->
    forM_ [("safe", "try again", "try again"), ("reflected", "Bearer fixture-key", "")] $
      \(scenario, wireMessage, expectedMessage) ->
        it (label ++ " keeps the delta, lane, status and request ID on a " ++ scenario ++ " protocol error") $ do
          let diagnostic msg = object
                [ "type" .= ("error" :: Text), "stream_id" .= ("lane.1" :: Text)
                , "status" .= (429 :: Int), "sequence_number" .= (2 :: Int)
                , "error" .= object
                    [ "type" .= ("rate_limit" :: Text), "code" .= ("slow_down" :: Text)
                    , "message" .= (msg :: Text), "param" .= ("input" :: Text)
                    , "headers" .= object ["x-request-id" .= ("req_safe" :: Text), "x-detail" .= msg]
                    , "extra" .= [msg, "safe"] ] ]
              peer socket = WS.sendTextData socket deltaWire >> WS.sendTextData socket (encode (diagnostic wireMessage))
          runPeer peer $ \socket -> do
            expectedDelta <- either fail pure (eitherDecode deltaWire)
            receive socket `shouldReturn` Right expectedDelta
            receive socket `shouldReturn` Right (diagnostic expectedMessage)
  let stable = fmap (fmap toJSON) . receiveResponseEvent
      beta = fmap (fmap toJSON) . receiveBetaResponseEvent
  forM_ [("stable snapshot", stable, failedSnapshot), ("beta snapshot", beta, failedSnapshot),
         ("beta injection", beta, pure . rejectedInjection)] $ \(label, receive, failure) ->
    forM_ [("safe", "try again", "try again"), ("redacted", "fixture-key", "")] $
      \(scenario, original, expected) ->
        it (label ++ " preserves partial text and safe fields with a " ++ scenario ++ " diagnostic") $ do
          wire <- failure original
          wanted <- failure expected
          let peer socket = WS.sendTextData socket deltaWire >> WS.sendTextData socket (encode wire)
          withPeer peer $ \socket -> do
            expectedDelta <- either fail pure (eitherDecode deltaWire)
            receive socket `shouldReturn` Right expectedDelta
            receive socket `shouldReturn` Right wanted
  it "rejects malformed JSON and binary messages as invalid events" $
    withPeer invalidPeer $ \socket -> do
      sendResponseEvent socket firstCommand `shouldReturn` Right ()
      receiveResponseEvent socket >>= (`shouldSatisfy` isInvalid)
      receiveResponseEvent socket `shouldReturn` Left (InvalidSocketMessage "Expected a WebSocket text message")
  forM_ [("stable upgrade", withPeer), ("multi-agent upgrade", withMultiAgentPeer)] $ \(label, runPeer) ->
    it (label ++ " retains typed beta provenance on one lane after a malformed item and abrupt EOF") $ do
      let command = R.BetaClientCreate R.mkBetaResponsesClientEventResponseCreate
            { R.betaResponsesClientEventResponseCreateStreamId = R.Present "lane.1"
            , R.betaResponsesClientEventResponseCreateModel = R.Present "fixture-model"
            , R.betaResponsesClientEventResponseCreateInput = R.Present (R.BetaResponsesWebSocketInputText "hello")
            }
          envelope = ",\"stream_id\":\"lane.1\""
          peer socket = do
            expectCommand socket
              "{\"type\":\"response.create\",\"stream_id\":\"lane.1\",\"model\":\"fixture-model\",\"input\":\"hello\"}"
            WS.sendTextData socket deltaWire
            mapM_ (WS.sendTextData socket) (provenanceEvents envelope)
            WS.sendTextData socket (provenanceEvent envelope "4" "3" (spawnItem "42"))
            -- Returning drops the connection without a Close frame.
      runPeer peer $ \socket -> do
        sendBetaResponseEvent socket command `shouldReturn` Right ()
        delta <- receiveBetaResponseEvent socket
        case delta of
          Right (R.BetaServerStream stream) -> do
            R.betaSocketStreamId stream `shouldBe` R.Present "lane.1"
            case R.betaSocketPayload stream of
              R.BetaSocketOutputTextDelta event -> R.betaResponseTextDeltaEventDelta event `shouldBe` "provisional"
              other -> fail ("Expected a beta text delta, got: " ++ show other)
          other -> fail ("Expected a beta stream event, got: " ++ show other)
        prefix <- replicateM 3 (receiveBetaResponseEvent socket)
        rejected <- receiveBetaResponseEvent socket
        case rejected of
          Left (InvalidSocketMessage diagnostic) -> diagnostic `shouldSatisfy` isInfixOf "call_id"
          other -> expectationFailure ("Expected a call_id decoding error, got: " ++ show other)
        receiveBetaResponseEvent socket `shouldReturn` Left SocketInterrupted
        items <- mapM (\event -> case event of
          Right (R.BetaServerStream stream) -> do
            R.betaSocketStreamId stream `shouldBe` R.Present "lane.1"
            case R.betaSocketPayload stream of
              R.BetaSocketOutputItemDone item -> pure item
              other -> fail ("Expected a beta output item, got: " ++ show other)
          other -> fail ("Expected a beta stream event, got: " ++ show other)) prefix
        expectProvenance items
  steeringSpec "stable" withPeer
    (\socket -> sendResponseEvent socket (R.ClientCreate (laneCommand "Tell me a story")))
    (\socket rid ordered -> sendResponseEvent socket (stableSteer rid ordered))
    (fmap (fmap stableSteeringEvent) . receiveResponseEvent)
  steeringSpec "opt-in beta" withMultiAgentPeer
    (\socket -> sendBetaResponseEvent socket (R.BetaClientCreate R.mkBetaResponsesClientEventResponseCreate
      { R.betaResponsesClientEventResponseCreateStreamId = R.Present "lane.1"
      , R.betaResponsesClientEventResponseCreateModel = R.Present "fixture-model"
      , R.betaResponsesClientEventResponseCreateInput = R.Present (R.BetaResponsesWebSocketInputText "Tell me a story")
      }))
    (\socket rid ordered -> sendBetaResponseEvent socket (betaSteer rid ordered))
    (fmap (fmap betaSteeringEvent) . receiveBetaResponseEvent)
  it "injects beta function outputs and receives created and failed acknowledgements" $
    withPeer betaInjectionPeer $ \socket -> do
      let inject rid = R.BetaClientInject (R.mkBetaResponseInjectEvent rid [R.BetaInjectFunctionCallOutput output])
          output = (R.mkBetaFunctionCallOutputItemParam (R.BetaFunctionCallOutputItemParamOutputText "42"))
            { R.betaFunctionCallOutputItemParamCallId = R.Present (Just "call_1") }
      sendBetaResponseEvent socket (inject "resp_A") `shouldReturn` Right ()
      created <- receiveBetaResponseEvent socket
      case created of
        Right (R.BetaServerInjectCreated ack) -> do
          R.betaResponseInjectCreatedEventResponseId ack `shouldBe` "resp_A"
          R.betaResponseInjectCreatedEventSequenceNumber ack `shouldBe` 7
          R.betaResponseInjectCreatedEventStreamId ack `shouldBe` R.Present "lane.1"
        other -> expectationFailure ("expected inject.created, got " ++ show other)
      sendBetaResponseEvent socket (inject "resp_missing") `shouldReturn` Right ()
      failed <- receiveBetaResponseEvent socket
      case failed of
        Right (R.BetaServerInjectFailed ack) -> do
          R.betaResponseInjectFailedEventResponseId ack `shouldBe` "resp_missing"
          R.betaResponseInjectFailedEventSequenceNumber ack `shouldBe` 8
          R.betaResponseInjectFailedEventStreamId ack `shouldBe` R.Present "lane.1"
          R.betaResponseInjectFailedEventInput ack `shouldBe` [toJSON output]
          let err = R.betaResponseInjectFailedEventError ack
          R.betaResponseInjectFailedEventErrorCode err `shouldBe` R.BetaResponseInjectFailedEventErrorCodeResponseNotFound
          R.betaResponseInjectFailedEventErrorMessage err `shouldBe` "Unknown response"
        other -> expectationFailure ("expected inject.failed, got " ++ show other)
  it "rejects an oversized beta append before writing and accepts the boundary on the same socket" $ do
    let cmd count = R.BetaClientContentPartBufferAppend (R.mkResponseContentPartBufferAppendEvent "buf" (T.replicate count "x"))
        padding = 524288 - fromIntegral (LBS.length (encode (cmd 0)))
    withPeer (\peer -> expectCommand peer (encode (cmd padding)) >> expectClose peer) $ \socket -> do
      sendBetaResponseEvent socket (cmd (padding + 1)) `shouldReturn`
        Left (InvalidSocketMessage "Encoded content_part_buffer.append exceeds 512 KiB")
      sendBetaResponseEvent socket (cmd padding) `shouldReturn` Right ()
  describe "encoded append size" $ do
    it "sends a maximum checked audio chunk and rejects one extra raw byte at construction" $ do
      let chunk size = R.bufferAppend "buf" (R.Present "lane.1") (BS.replicate size 255)
      chunk (256 * 1024 + 1) `shouldBe` Nothing
      record <- maybe (fail "maximum checked append was rejected") pure (chunk (256 * 1024))
      let command = R.ClientContentPartBufferAppend record
      LBS.length (encode command) `shouldSatisfy` (< 524288)
      withPeer (\peer -> expectTextBytes peer command >> expectClose peer) $ \socket ->
        sendResponseEvent socket command `shouldReturn` Right ()
    it "sends unchecked appends one byte below and exactly at the encoded limit" $ do
      let commands = map sizedAppend [524287, 524288]
      map (LBS.length . encode) commands `shouldBe` [524287, 524288]
      withPeer (\peer -> mapM_ (expectTextBytes peer) commands >> expectClose peer) $ \socket ->
        forM_ commands $ \command -> sendResponseEvent socket command `shouldReturn` Right ()
    it "rejects one byte over before writing and still sends a larger create on the same socket" $ do
      let oversized = sizedAppend 524289
          create = R.ClientCreate (laneCommand (T.replicate 524289 "a"))
      LBS.length (encode oversized) `shouldBe` 524289
      LBS.length (encode create) `shouldSatisfy` (> 524288)
      withPeer (\peer -> expectTextBytes peer create >> expectClose peer) $ \socket -> do
        rejected <- sendResponseEvent socket oversized
        sendResponseEvent socket create `shouldReturn` Right ()
        rejected `shouldBe` Left (InvalidSocketMessage "Encoded content_part_buffer.append exceeds 512 KiB")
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

data SteeringEvent
  = SteerCreated Text
  | SteerDelta Text
  | SteerQueued R.ResponseSteerAcceptedEvent
  | SteerPending R.ResponseSteerPendingEvent
  | SteerFailed Value
  | SteerIncomplete Text Bool Value
  | SteerCompleted Text
  | UnexpectedSteeringEvent Value
  deriving (Eq, Show)

stableSteeringEvent :: R.ResponsesServerEvent -> SteeringEvent
stableSteeringEvent event = case event of
  R.ServerSteerAccepted ack -> SteerQueued ack
  R.ServerSteerPending ack -> SteerPending ack
  R.ServerSteerFailed ack -> SteerFailed (toJSON ack)
  R.ServerStream stream -> case R.socketPayload stream of
    R.SocketCreated created -> SteerCreated (R.responseId (R.responseCreatedEventResponse created))
    R.SocketOutputTextDelta delta -> SteerDelta (R.responseTextDeltaEventDelta delta)
    R.SocketIncomplete incomplete ->
      let response = R.responseIncompleteEventResponse incomplete
          reason = R.responseIncompleteDetailsValueReason <$> R.responseIncompleteDetails response
      in SteerIncomplete (R.responseId response)
        (reason == Just (R.Present R.ResponseIncompleteDetailsValueReasonSteered))
        (toJSON (R.responseOutput response))
    R.SocketCompleted completed -> SteerCompleted (R.responseId (R.responseCompletedEventResponse completed))
    _ -> unexpected
  _ -> unexpected
  where
    unexpected = UnexpectedSteeringEvent (toJSON event)

betaSteeringEvent :: R.BetaResponsesServerEvent -> SteeringEvent
betaSteeringEvent event = case event of
  R.BetaServerSteerAccepted ack -> SteerQueued ack
  R.BetaServerSteerPending ack -> SteerPending ack
  R.BetaServerSteerFailed ack -> SteerFailed (toJSON ack)
  R.BetaServerStream stream -> case R.betaSocketPayload stream of
    R.BetaSocketCreated created -> SteerCreated (R.betaResponseId (R.betaResponseCreatedEventResponse created))
    R.BetaSocketOutputTextDelta delta -> SteerDelta (R.betaResponseTextDeltaEventDelta delta)
    R.BetaSocketIncomplete incomplete ->
      let response = R.betaResponseIncompleteEventResponse incomplete
          reason = R.betaResponseIncompleteDetailsValueReason <$> R.betaResponseIncompleteDetails response
      in SteerIncomplete (R.betaResponseId response)
        (reason == Just (R.Present R.BetaResponseIncompleteDetailsValueReasonSteered))
        (toJSON (R.betaResponseOutput response))
    R.BetaSocketCompleted completed -> SteerCompleted (R.betaResponseId (R.betaResponseCompletedEventResponse completed))
    _ -> unexpected
  _ -> unexpected
  where
    unexpected = UnexpectedSteeringEvent (toJSON event)

data SteeringInput = PlainSteer | OrderedSteer

steerParts :: [R.InputTextContentParam]
steerParts = map R.mkInputTextContentParam ["Keep the opening.", "Change the ending."]

stableSteer :: Text -> SteeringInput -> R.ResponsesClientEvent
stableSteer rid shape = R.ClientSteer (R.ResponseSteerEvent rid input)
  where
    input = case shape of
      PlainSteer -> R.ResponseSteerInputText "Make it shorter."
      OrderedSteer -> R.ResponseSteerInputResponseSteerInputItemList
        (R.mkResponseSteerInputItem (R.UserMessageItemParamContentItems
          (map R.UserMessageItemParamContentOption1ElementInputText steerParts)) :| [])

betaSteer :: Text -> SteeringInput -> R.BetaResponsesClientEvent
betaSteer rid shape = R.BetaClientSteer (R.BetaResponseSteerEvent rid input)
  where
    input = case shape of
      PlainSteer -> R.BetaResponseSteerInputText "Make it shorter."
      OrderedSteer -> R.BetaResponseSteerInputResponseSteerInputItemList
        (R.mkBetaResponseSteerInputItem (R.BetaUserMessageItemParamContentItems
          (map R.BetaUserMessageItemParamContentOption1ElementInputText steerParts)) :| [])

steeringSpec
  :: String
  -> ((WS.Connection -> Expectation) -> (ResponsesSocket -> Expectation) -> Expectation)
  -> (ResponsesSocket -> IO (Either SocketError ()))
  -> (ResponsesSocket -> Text -> SteeringInput -> IO (Either SocketError ()))
  -> (ResponsesSocket -> IO (Either SocketError SteeringEvent))
  -> Spec
steeringSpec profile runPeer create steer receive = describe (profile ++ " steering") $ do
  forM_ [("completes", True), ("disconnects from", False)] $ \(label, completes) ->
    it (label ++ " the automatic successor after a queued steer") $
      runPeer (successorPeer completes) $ \socket -> do
        original <- startSteering socket PlainSteer
        let accepted = (R.mkResponseSteerAcceptedEvent 3
              (R.mkResponseSteerAcceptedEventSteer "steer_1" original))
              { R.responseSteerAcceptedEventStreamId = R.Present "lane.1" }
        receive socket `shouldReturn` Right (SteerQueued accepted)
        partial <- either fail pure (eitherDecode partialSteerOutput)
        receive socket `shouldReturn` Right (SteerIncomplete original True partial)
        successor <- expectCreated socket "resp_successor"
        if completes
          then receive socket `shouldReturn` Right (SteerCompleted successor)
          else receive socket `shouldReturn` Left SocketInterrupted
  it "preserves ordered user content, pending tool correlation and typed failure" $
    runPeer pendingSteerPeer $ \socket -> do
      original <- startSteering socket OrderedSteer
      let required = R.ResponseSteerRequiredInputFunctionCallOutput
            (R.ResponseSteerRequiredInputOption1 "call_C" "lookup")
          pending = (R.mkResponseSteerPendingEvent 3
            (R.mkResponseSteerPendingEventSteer "steer_1" original)
            "waiting_for_required_input" (required :| []))
            { R.responseSteerPendingEventStreamId = R.Present "lane.1" }
      receive socket `shouldReturn` Right (SteerPending pending)
      receive socket `shouldReturn` Right (SteerCompleted original)
      rejected <- either fail pure (eitherDecode failedSteerWire)
      receive socket `shouldReturn` Right (SteerFailed rejected)
  where
    expectCreated socket expected = do
      event <- receive socket
      case event of
        Right (SteerCreated rid) -> do
          rid `shouldBe` expected
          pure rid
        other -> fail ("expected a created response, got " ++ show other)
    startSteering socket shape = do
      create socket `shouldReturn` Right ()
      original <- expectCreated socket "resp_original"
      receive socket `shouldReturn` Right (SteerDelta "provisional")
      steer socket original shape `shouldReturn` Right ()
      pure original

steerPeerStart :: WS.Connection -> LBS.ByteString -> Expectation
steerPeerStart peer input = do
  expectCommand peer "{\"type\":\"response.create\",\"stream_id\":\"lane.1\",\"model\":\"fixture-model\",\"input\":\"Tell me a story\"}"
  WS.sendTextData peer (responseSnapshotWire "created" "1" "resp_original" "in_progress" "null" "[]")
  WS.sendTextData peer (textDeltaWire "2")
  expectCommand peer ("{\"type\":\"response.steer\",\"previous_response_id\":\"resp_original\",\"input\":" <> input <> "}")

successorPeer :: Bool -> WS.Connection -> Expectation
successorPeer completes peer = do
  steerPeerStart peer "\"Make it shorter.\""
  -- Acceptance acknowledges the queue entry. The original snapshot and the
  -- successor arrive as separate events without another client command.
  WS.sendTextData peer ("{\"type\":\"response.steer.accepted\",\"sequence_number\":3," <> steerCorrelation <> "}")
  WS.sendTextData peer (responseSnapshotWire "incomplete" "4" "resp_original" "incomplete"
    "{\"reason\":\"steered\"}" partialSteerOutput)
  WS.sendTextData peer (responseSnapshotWire "created" "5" "resp_successor" "in_progress" "null" "[]")
  -- Returning drops the TCP connection before completion in the control case.
  if completes
    then do
      WS.sendTextData peer (terminalWire "6" "resp_successor" "[]")
      expectClose peer
    else pure ()

pendingSteerPeer :: WS.Connection -> Expectation
pendingSteerPeer peer = do
  steerPeerStart peer orderedSteerWire
  WS.sendTextData peer ("{\"type\":\"response.steer.pending\",\"sequence_number\":3," <> steerCorrelation
    <> ",\"reason\":\"waiting_for_required_input\",\"required_input\":[{\"type\":\"function_call_output\",\"call_id\":\"call_C\",\"name\":\"lookup\"}]}")
  WS.sendTextData peer (terminalWire "4" "resp_original" functionOutput)
  WS.sendTextData peer failedSteerWire
  expectClose peer

steerCorrelation, orderedSteerWire, failedSteerWire, partialSteerOutput :: LBS.ByteString
steerCorrelation = "\"stream_id\":\"lane.1\",\"steer\":{\"id\":\"steer_1\",\"previous_response_id\":\"resp_original\"}"
orderedSteerWire = "[{\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"Keep the opening.\"},"
  <> "{\"type\":\"input_text\",\"text\":\"Change the ending.\"}]}]"
failedSteerWire = "{\"type\":\"response.steer.failed\",\"sequence_number\":5,\"stream_id\":\"lane.1\","
  <> "\"steer\":{\"id\":\"steer_1\",\"previous_response_id\":\"resp_original\",\"input\":" <> orderedSteerWire <> "},"
  <> "\"error\":{\"type\":\"invalid_request_error\",\"code\":\"response_already_completed\",\"message\":\"Original response completed\"}}"
partialSteerOutput = "[{\"type\":\"message\",\"id\":\"item_text\",\"role\":\"assistant\",\"status\":\"incomplete\","
  <> "\"content\":[{\"type\":\"output_text\",\"text\":\"provisional\",\"annotations\":[],\"logprobs\":[]}]}]"

responseSnapshotWire
  :: LBS.ByteString -> LBS.ByteString -> LBS.ByteString -> LBS.ByteString
  -> LBS.ByteString -> LBS.ByteString -> LBS.ByteString
responseSnapshotWire kind number rid status details output =
  "{\"type\":\"response." <> kind <> "\",\"stream_id\":\"lane.1\",\"sequence_number\":" <> number
  <> ",\"response\":{\"object\":\"response\",\"id\":\"" <> rid <> "\",\"status\":\"" <> status <> "\",\"created_at\":1,"
  <> "\"access_programs\":null,\"metadata\":{},\"error\":null,\"incomplete_details\":" <> details
  <> ",\"instructions\":null,\"temperature\":1,\"top_p\":1,\"tools\":[],\"tool_choice\":\"auto\","
  <> "\"model\":\"fixture-model\",\"parallel_tool_calls\":false,\"output\":" <> output <> "}}"

failedSnapshot :: Text -> IO Value
failedSnapshot msg = do
  fields <- either fail pure (eitherDecode (LBS.fromStrict
    (snapshot "resp_failed" ",\"status\":\"failed\",\"incomplete_details\":null")))
  let diagnostic = object ["code" .= ("server_error" :: Text), "message" .= msg, "param" .= ("input" :: Text)]
  pure $ object ["type" .= ("response.failed" :: Text), "stream_id" .= ("lane.1" :: Text),
                 "sequence_number" .= (2 :: Int), "response" .= Object (KM.insert "error" diagnostic fields)]

rejectedInjection :: Text -> Value
rejectedInjection msg = object
  [ "type" .= ("response.inject.failed" :: Text), "stream_id" .= ("lane.1" :: Text)
  , "sequence_number" .= (2 :: Int), "response_id" .= ("resp_missing" :: Text)
  , "input" .= [object ["type" .= ("function_call_output" :: Text), "call_id" .= ("call_1" :: Text),
                        "output" .= ("42" :: Text)]]
  , "error" .= object ["code" .= ("response_not_found" :: Text), "message" .= msg,
                       "detail" .= [msg, "safe"]]
  ]

-- Include UTF-8 and a JSON escape in the unchecked record. Only the ASCII
-- padding contributes exactly one encoded byte per character.
sizedAppend :: Int -> R.ResponsesClientEvent
sizedAppend size = command (T.replicate (size - overhead) "A")
  where
    overhead = fromIntegral (LBS.length (encode (command "")))
    command padding = R.ClientContentPartBufferAppend
      (R.mkResponseContentPartBufferAppendEvent "buf" ("é\"" <> padding))

expectTextBytes :: WS.Connection -> R.ResponsesClientEvent -> Expectation
expectTextBytes peer command = do
  message <- WS.receiveDataMessage peer
  case message of
    WS.Text bytes _ -> (bytes == encode command) `shouldBe` True
    WS.Binary _ -> expectationFailure "expected a text frame"

continuationPeer :: WS.Connection -> IO ()
continuationPeer socket = do
  expectCommand socket firstWire
  WS.sendTextData socket (terminalWire "1" "resp_A" functionOutput)
  expectCommand socket continuationWire
  WS.sendTextData socket (terminalWire "2" "resp_D" "[]")
  expectClose socket

betaInjectionPeer :: WS.Connection -> Expectation
betaInjectionPeer peer = do
  let input = "[{\"type\":\"function_call_output\",\"call_id\":\"call_1\",\"output\":\"42\"}]"
      injection rid = "{\"type\":\"response.inject\",\"response_id\":\"" <> rid <> "\",\"input\":" <> input <> "}"
  expectCommand peer (injection "resp_A")
  WS.sendTextData peer ("{\"type\":\"response.inject.created\",\"response_id\":\"resp_A\",\"sequence_number\":7,\"stream_id\":\"lane.1\"}" :: LBS.ByteString)
  expectCommand peer (injection "resp_missing")
  WS.sendTextData peer ("{\"type\":\"response.inject.failed\",\"response_id\":\"resp_missing\",\"sequence_number\":8,\"stream_id\":\"lane.1\",\"input\":" <> input <>
    ",\"error\":{\"code\":\"response_not_found\",\"message\":\"Unknown response\"}}")
  expectClose peer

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
  wanted <- either fail pure (eitherDecode expected :: Either String Value)
  message <- WS.receiveDataMessage socket
  case message of
    WS.Text actual _ -> eitherDecode actual `shouldBe` Right wanted
    WS.Binary _ -> expectationFailure "expected a JSON text frame"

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

withMultiAgentPeer :: (WS.Connection -> IO ()) -> (ResponsesSocket -> IO ()) -> Expectation
withMultiAgentPeer server client =
  withUpgradePeer ["responses_multi_agent=v1"] server $ \connect ->
    withMultiAgentResponsesWebSocketUsing connect "fixture-key" client `shouldReturn` Right ()

disconnected :: WS.Connection -> Expectation
disconnected socket =
  shouldThrow (WS.receiveData socket :: IO LBS.ByteString) (== WS.ConnectionClosed)

withManagedPeer :: (WS.Connection -> IO ()) -> (IO Transport.Connection -> Expectation) -> Expectation
withManagedPeer = withUpgradePeer []

withUpgradePeer :: [BS.ByteString] -> (WS.Connection -> IO ()) -> (IO Transport.Connection -> Expectation) -> Expectation
withUpgradePeer betaHeaders server = withListener $ \sock -> do
  pending <- WS.makePendingConnection sock WS.defaultConnectionOptions
  let request = WS.pendingRequest pending
  WS.requestPath request `shouldBe` "/v1/responses"
  lookup "Host" (WS.requestHeaders request) `shouldBe` Just "api.openai.com"
  lookup "Authorization" (WS.requestHeaders request) `shouldBe` Just "Bearer fixture-key"
  [value | (name, value) <- WS.requestHeaders request, name == "OpenAI-Beta"] `shouldBe` betaHeaders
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
  responseSnapshotWire "completed" sequenceNumber rid "completed" "null" output

functionOutput, errorWire, deltaWire :: LBS.ByteString
functionOutput = "[{\"type\":\"function_call\",\"id\":\"item_B\",\"call_id\":\"call_C\",\"name\":\"lookup\",\"arguments\":\"{}\"}]"
errorWire = "{\"type\":\"error\",\"status\":400,\"stream_id\":\"lane.1\",\"error\":{\"type\":\"invalid_request_error\","
  <> "\"code\":\"previous_response_not_found\",\"message\":\"Previous response not found.\"}}"
deltaWire = textDeltaWire "1"

textDeltaWire :: LBS.ByteString -> LBS.ByteString
textDeltaWire number = "{\"type\":\"response.output_text.delta\",\"sequence_number\":" <> number <> ",\"stream_id\":\"lane.1\","
  <> "\"item_id\":\"item_text\",\"output_index\":0,\"content_index\":0,\"delta\":\"provisional\",\"logprobs\":[]}"
