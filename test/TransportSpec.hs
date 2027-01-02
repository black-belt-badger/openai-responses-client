{-# LANGUAGE OverloadedStrings #-}
module TransportSpec (spec) where

import Control.Concurrent (forkFinally, killThread)
import Control.Concurrent.MVar (MVar, newEmptyMVar, takeMVar, tryPutMVar)
import Control.Exception (AsyncException(ThreadKilled), Exception(..), asyncExceptionFromException,
                          asyncExceptionToException, bracket, throwIO, throwTo)
import Control.Monad (forM_, void, when)
import Data.Aeson (FromJSON, decode, encode, object, ToJSON, toJSON, (.=), Value(String, Object))
import qualified Data.Aeson.KeyMap as KM
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.Aeson.Types (Pair)
import Data.ByteString.Builder (Builder, byteString)
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (atomicModifyIORef', modifyIORef', newIORef, readIORef)
import Data.List (isInfixOf)
import Data.Text (Text)
import qualified Data.Text.Encoding as TE
import qualified Network.HTTP.Client as HTTP
import qualified Network.HTTP.Client.Internal as Internal
import Network.HTTP.Types
import qualified Network.Wai as Wai
import Network.Wai.Handler.Warp (testWithApplication)
import qualified OpenAI.Responses as R
import OpenAI.Responses.API
import OpenAI.Responses.Client
import OpenAI.Responses.Stream (StreamError(Interrupted, ServiceEvent), StreamEvent(FunctionCallArgumentsDelta, OtherEvent, TextDelta))
import SseFixture (frame, snapshot, terminalFrameBytes, spawnItem, spawnOutputItem,
                   childMessageItem, childToolItem, provenanceEvents, expectProvenance)
import System.Timeout (timeout)
import Test.Hspec

spec :: Spec
spec = do
  legacySpec
  httpMatrixSpec
  betaMultiAgentHttpSpec
  betaMultiAgentSseSpec
  httpSequenceSpec
  sseContinuationSpec
  typedBackgroundWindowSpec
  typedSseContinuationSpec
  transportRecoverySpec
  httpErrorBodySpec
  redactionSpec
  callbackFailureSpec
  cleanupPrecedenceSpec
  framingSpec

legacySpec :: Spec
legacySpec = describe "POST /v1/responses over a loopback socket" $ do
  it "sends the documented request and extracts ordered answer text" $
    runFixture status200 successBody `shouldReturn` Right (TextResponse "resp_local" ["first", "second"])
  it "preserves a rate-limit status" $
    runFixture status429 "{}" `shouldReturn` Left (HttpError 429)
  it "retains HTTP status, server error and request ID on a detailed call" $
    runWith createDetailed status429 "{\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"try later\"}}"
      `shouldReturn` Left (ApiError 429 (Just "req_fixture") (Just (ServiceError (Just "rate_limit_exceeded") "try later")))
  it "reports malformed JSON in a successful HTTP response" $ do
    result <- runFixture status200 "{"
    result `shouldSatisfy` isDecodeError
  describe "streamResponse" $ do
    it "delivers the delta before the peer sends the completed response" $
      runStreamWithTail completedFrame `shouldReturn`
        ([TextDelta "part"], Right (Response "resp_local" Completed []))
    it "routes multipart, repeated and unknown frames through the public callback" $ do
      let toolFrame = "data: {\"type\":\"response.function_call_arguments.delta\",\n"
               <> "data: \"item_id\":\"item_fn\",\"output_index\":1,\"sequence_number\":2,\"delta\":\"{}\"}\n\n"
          unknown = "data: {\"type\":\"response.future.event\",\"sequence_number\":3}\n\n"
          tool = FunctionCallArgumentsDelta (R.mkResponseFunctionCallArgumentsDeltaEvent "item_fn" 1 2 "{}")
      runStreamWithTail (toolFrame <> toolFrame <> unknown <> completedFrame) `shouldReturn`
        ([TextDelta "part", tool, tool, OtherEvent "response.future.event"], Right (Response "resp_local" Completed []))
    it "returns Interrupted on EOF after delivering the delta" $
      runStreamWithTail mempty `shouldReturn`
        ([TextDelta "part"], Left (StreamFailure Interrupted))
    it "returns Interrupted when EOF cuts off the completed frame" $
      runStreamWithTail "data: {\"type\":\"response.completed\",\"response\":" `shouldReturn`
        ([TextDelta "part"], Left (StreamFailure Interrupted))
  where
    isDecodeError (Left (InvalidResponse _)) = True
    isDecodeError _ = False

runFixture :: Status -> LBS.ByteString -> IO (Either ClientError TextResponse)
runFixture = runWith createResponse

runWith :: (Client -> TextRequest -> IO a) -> Status -> LBS.ByteString -> IO a
runWith send status body = runLoopback [] response send
  where
    response = Wai.responseLBS status [(hContentType,"application/json"), ("x-request-id","req_fixture")] body

runStreamWithTail :: Builder -> IO ([StreamEvent], Either ClientError Response)
runStreamWithTail suffix = do
  acknowledged <- newEmptyMVar
  observed <- newIORef []
  let onEvent event = do
        modifyIORef' observed (event :)
        void (tryPutMVar acknowledged ())
      response = Wai.responseStream status200 [(hContentType, "text/event-stream")] $ \write flush -> do
        write "data: {\"type\":\"response.output_text.delta\",\"delta\":\"part\"}\n\n"
        flush
        -- A missed callback produces InvalidEvent, so even the EOF cases fail.
        ready <- timeout 5000000 (takeMVar acknowledged)
        case ready of
          Just () -> write suffix
          Nothing -> write "data: invalid-json\n\n"
  result <- runLoopback ["stream" .= True] response $ \client payload ->
    streamResponse client payload onEvent
  events <- reverse <$> readIORef observed
  pure (events, result)

completedFrame :: Builder
completedFrame = byteString (terminalFrameBytes "completed" "resp_local")

runLoopback :: [Pair] -> Wai.Response -> (Client -> TextRequest -> IO a) -> IO a
runLoopback extraFields response send =
  withLoopbackClient app (\client -> send client (TextRequest "fixture-model" "hello"))
  where
    app req respond = do
      payload <- Wai.strictRequestBody req
      let valid = and
            [ Wai.requestMethod req == methodPost
            , Wai.rawPathInfo req == "/v1/responses"
            , lookup hAuthorization (Wai.requestHeaders req) == Just "Bearer fixture-key"
            , lookup hContentType (Wai.requestHeaders req) == Just "application/json"
            , decode payload == Just (object (["model" .= String "fixture-model", "input" .= String "hello"] ++ extraFields))
            ]
      respond $ if valid then response
                         else Wai.responseLBS status400 [] "unexpected request"

withLoopbackClient :: Wai.Application -> (Client -> IO a) -> IO a
withLoopbackClient = withLoopbackSettings HTTP.defaultManagerSettings

withLoopbackSettings :: HTTP.ManagerSettings -> Wai.Application -> (Client -> IO a) -> IO a
withLoopbackSettings baseSettings app send = testWithApplication (pure app) $ \port -> do
  destinations <- newIORef []
  let redirect req = do
        modifyIORef' destinations ((HTTP.host req, HTTP.secure req) :)
        pure req { HTTP.secure = False, HTTP.host = "127.0.0.1", HTTP.port = port }
      settings = HTTP.managerSetProxy HTTP.noProxy baseSettings
  manager <- HTTP.newManager settings { HTTP.managerModifyRequest = redirect }
  result <- send (newClientWithManager manager "fixture-key")
  seen <- reverse <$> readIORef destinations
  take 1 seen `shouldBe` [("api.openai.com", True)]
  pure result

successBody :: LBS.ByteString
successBody = "{\"id\":\"resp_local\",\"output\":[{\"type\":\"reasoning\"},{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"first\"},{\"type\":\"output_text\",\"text\":\"second\"}]}]}"

httpMatrixSpec :: Spec
httpMatrixSpec = describe "typed Responses HTTP over loopback" $ do
  let root = "/v1/responses"
      resource = root <> "/resp%2Fa%3F%20b"
      rid = "resp/a? b"
      beta = R.MultiAgentV1
      optIn = Just "responses_multi_agent=v1"
      betaQuery = [("beta", Just "true")]
      includes = [R.IncludeEnumFileSearchCallResults, R.IncludeEnumReasoningEncryptedContent]
      retrieve = R.retrieveDefaults
        { R.retrieveInclude = R.Present includes, R.stream = R.Present False
        , R.startingAfter = R.Present 7, R.includeObfuscation = R.Present False }
      retrieveQuery = [("include", Just "file_search_call.results")
                      ,("include", Just "reasoning.encrypted_content"),("stream", Just "false")
                      ,("starting_after", Just "7"),("include_obfuscation", Just "false")]
      page = R.listDefaults
        { R.limit = maybe R.Omitted R.Present (R.pageSize 2), R.order = R.Present R.Ascending
        , R.after = R.Present "item+ /?", R.listInclude = R.Present includes }
      pageQuery = [("limit", Just "2"),("order", Just "asc"),("after", Just "item+ /?")]
                  ++ take 2 retrieveQuery
      betaCreate = R.mkBetaCreateResponse
        { R.betaCreateResponseModel = R.Present "m", R.betaCreateResponseInput = R.Present (R.BetaInputParamText "hi") }
      stableCount = R.mkTokenCountsBody { R.tokenCountsBodyModel = R.Present (Just "m") }
      betaCount = R.mkBetaTokenCountsBody { R.betaTokenCountsBodyModel = R.Present (Just "m") }
      createBody = "{\"model\":\"m\",\"input\":\"hi\"}"
      modelBody = "{\"model\":\"m\"}"
      deleted = "{\"object\":\"response.deleted\",\"id\":\"resp/a? b\",\"deleted\":true}"
      counted = "{\"object\":\"response.input_tokens\",\"input_tokens\":3}"
      check label request verb route query betaHeader sent reply =
        it label $ do
          result <- runOperation request verb route query betaHeader sent status200 reply
          (Just . toJSON <$> result) `shouldBe` Right (decode reply)
  check "stable create" (R.Create (R.textCreate "m" "hi"))
    methodPost root [] Nothing createBody (responseFixture "queued")
  check "stable retrieve" (R.Retrieve rid retrieve)
    methodGet resource retrieveQuery Nothing "" (responseFixture "completed")
  check "stable delete" (R.Delete rid)
    methodDelete resource [] Nothing "" deleted
  check "stable cancel" (R.Cancel rid)
    methodPost (resource <> "/cancel") [] Nothing "" (responseFixture "cancelled")
  check "stable list input items" (R.ListInputs rid page)
    methodGet (resource <> "/input_items") pageQuery Nothing "" finalPage
  check "stable count tokens" (R.CountInputTokens stableCount)
    methodPost (root <> "/input_tokens") [] Nothing modelBody counted
  check "stable compact" (R.Compact (R.mkCompactResponseMethodPublicBody (Just "m")))
    methodPost (root <> "/compact") [] Nothing modelBody compactFixture
  check "beta create" (R.BetaCreate beta betaCreate)
    methodPost root betaQuery optIn createBody (responseFixture "queued")
  check "beta retrieve" (R.BetaRetrieve beta rid retrieve)
    methodGet resource (betaQuery ++ retrieveQuery) optIn "" (responseFixture "completed")
  check "beta delete" (R.BetaDelete beta rid)
    methodDelete resource betaQuery optIn "" deleted
  check "beta cancel" (R.BetaCancel beta rid)
    methodPost (resource <> "/cancel") betaQuery optIn "" (responseFixture "cancelled")
  check "beta list input items" (R.BetaListInputs beta rid page)
    methodGet (resource <> "/input_items") (betaQuery ++ pageQuery) optIn "" finalPage
  check "beta count tokens" (R.BetaCountInputTokens beta betaCount)
    methodPost (root <> "/input_tokens") betaQuery optIn modelBody counted
  check "beta compact" (R.BetaCompact beta (R.mkBetaCompactResponseMethodPublicBody (Just "m")))
    methodPost (root <> "/compact") betaQuery optIn modelBody compactFixture
  check "beta query alone leaves the optional header absent" (R.BetaDelete R.Beta rid)
    methodDelete resource betaQuery Nothing "" deleted
  it "preserves missing-response status, request ID and error details" $
    runOperation (R.Retrieve rid R.retrieveDefaults) methodGet resource [] Nothing ""
      status404 "{\"error\":{\"code\":\"response_not_found\",\"message\":\"gone\"}}"
      `shouldReturn` Left (ApiError 404 (Just "req_matrix") (Just (ServiceError (Just "response_not_found") "gone")))
  it "preserves beta rate-limit status and request ID on a malformed error" $
    runOperation (R.BetaRetrieve beta rid R.retrieveDefaults) methodGet resource betaQuery optIn ""
      status429 "{" `shouldReturn` Left (ApiError 429 (Just "req_matrix") Nothing)
  it "rejects a malformed JSON success body" $ do
    result <- runOperation (R.Delete rid) methodDelete resource [] Nothing "" status200 "{"
    result `shouldSatisfy` isInvalidSuccess
  it "rejects JSON create and retrieve with SSE enabled before sending a request" $ do
    manager <- HTTP.newManager HTTP.defaultManagerSettings
      { HTTP.managerModifyRequest = \_ -> fail "streaming request reached the HTTP manager" }
    let client = newClientWithManager manager "fixture-key"
        create = (R.textCreate "m" "hi") { R.createResponseStream = R.Present (Just True) }
        options = R.retrieveDefaults { R.stream = R.Present True }
    executeResponseRequest client (R.Create create)
      `shouldReturn` Left (InvalidResponse "Expected a JSON Responses operation")
    executeResponseRequest client (R.BetaRetrieve beta rid options)
      `shouldReturn` Left (InvalidResponse "Expected a JSON Responses operation")
  where
    isInvalidSuccess (Left (InvalidResponse _)) = True
    isInvalidSuccess _ = False

runOperation :: FromJSON result
             => R.Request result event -> Method -> ByteString -> Query -> Maybe ByteString
             -> LBS.ByteString -> Status -> LBS.ByteString -> IO (Either ClientError result)
runOperation request verb route query betaHeader sent status reply =
  withOperations [OperationStep verb route query betaHeader sent status reply] $ \client ->
    executeResponseRequest client request

data OperationStep = OperationStep Method ByteString Query (Maybe ByteString)
                                   LBS.ByteString Status LBS.ByteString

withOperations :: [OperationStep] -> (Client -> IO a) -> IO a
withOperations = withOperationBodies matchesJsonBody
  where
    matchesJsonBody expected actual
      | LBS.null expected = LBS.null actual
      | otherwise = (decode actual :: Maybe Value) == decode expected

withOperationBodies :: (LBS.ByteString -> LBS.ByteString -> Bool)
                    -> [OperationStep] -> (Client -> IO a) -> IO a
withOperationBodies matchesBody steps send = do
  requests <- newIORef 0
  let app req respond = do
        index <- atomicModifyIORef' requests (\n -> (n + 1, n))
        payload <- Wai.strictRequestBody req
        respond $ case drop index steps of
          OperationStep verb route query betaHeader sent status reply : _
            | matches req payload verb route query betaHeader sent ->
                Wai.responseLBS status [(hContentType, "application/json"), ("x-request-id", "req_matrix")] reply
          _ -> Wai.responseLBS status400 [] "unexpected operation request"
  result <- withLoopbackClient app send
  readIORef requests `shouldReturn` length steps
  pure result
  where
    matches req payload verb route query betaHeader sent = and
      [ Wai.requestMethod req == verb, Wai.rawPathInfo req == route, Wai.queryString req == query
      , lookup hAuthorization headers == Just "Bearer fixture-key"
      , lookup hAccept headers == Just "application/json"
      , lookup hContentType headers == contentType
      , [value | (name, value) <- headers, name == "OpenAI-Beta"] == maybe [] pure betaHeader
      , matchesBody sent payload ]
      where
        headers = Wai.requestHeaders req
        contentType = if LBS.null sent then Nothing else Just "application/json"

betaMultiAgentHttpSpec :: Spec
betaMultiAgentHttpSpec = describe "typed beta multi-agent HTTP create over loopback" $ do
  it "decodes the spawn exchange, child message and child function call with explicit opt-in" $ do
    response <- runBeta R.MultiAgentV1 optIn (multiAgentResponse spawnCallId) >>= requireSuccess
    case R.betaResponseOutput response of
      [ R.BetaOutputItemMultiAgentCall spawn
        , R.BetaOutputItemMultiAgentCallOutput spawnOutput
        , R.BetaOutputItemAgentMessage message
        , R.BetaOutputItemFunctionCall call ] -> do
          R.betaMultiAgentCallAction spawn `shouldBe` R.BetaMultiAgentActionSpawnAgent
          R.betaMultiAgentCallAgent spawn `shouldBe` R.Omitted
          R.betaMultiAgentCallCallId spawn `shouldBe` "call_spawn"
          R.betaMultiAgentCallOutputAction spawnOutput `shouldBe` R.BetaMultiAgentActionSpawnAgent
          R.betaMultiAgentCallOutputCallId spawnOutput `shouldBe` R.betaMultiAgentCallCallId spawn
          map R.outputTextContentText (R.betaMultiAgentCallOutputOutput spawnOutput) `shouldBe` ["child_1"]
          case R.betaAgentMessageAgent message of
            R.Present agent -> R.betaAgentTagAgentName agent `shouldBe` "child_1"
            R.Omitted -> expectationFailure "Missing child message agent"
          R.betaAgentMessageAuthor message `shouldBe` "child_1"
          R.betaAgentMessageRecipient message `shouldBe` "parent"
          case R.betaAgentMessageContent message of
            [R.BetaAgentMessageContentElementText part] -> R.textContentText part `shouldBe` "Ready"
            content -> expectationFailure ("Unexpected child message content: " ++ show content)
          case R.betaFunctionToolCallAgent call of
            R.Present (Just agent) -> R.betaAgentTagAgentName agent `shouldBe` "child_1"
            agent -> expectationFailure ("Unexpected child function agent: " ++ show agent)
          R.betaFunctionToolCallCallId call `shouldBe` "call_child"
          R.betaFunctionToolCallAsync call `shouldBe` R.Omitted
          case R.betaFunctionToolCallCaller call of
            R.Present (Just (R.ToolCallCallerProgram caller)) ->
              R.programToolCallCallerCallerId caller `shouldBe` "call_program"
            caller -> expectationFailure ("Unexpected child function caller: " ++ show caller)
      items -> expectationFailure ("Unexpected beta output items: " ++ show items)

  it "sends the beta query without the optional header for plain Beta" $ do
    response <- runBeta R.Beta Nothing (responseFixture "completed") >>= requireSuccess
    R.betaResponseId response `shouldBe` "resp/a? b"

  it "rejects a recognized spawn item with a non-string call_id" $ do
    result <- runBeta R.MultiAgentV1 optIn (multiAgentResponse "42")
    case result of
      Left (InvalidResponse diagnostic) -> show diagnostic `shouldContain` "call_id"
      other -> expectationFailure ("Expected a call_id decoding error, got: " ++ show other)

  it "keeps the stable create request bytes and omits the beta query and header" $ do
    let step = OperationStep methodPost "/v1/responses" [] Nothing
          "{\"input\":\"hi\",\"model\":\"m\"}" status200 (responseFixture "completed")
    response <- withOperationBodies (==) [step] (\client ->
      executeResponseRequest client (R.Create (R.textCreate "m" "hi"))) >>= requireSuccess
    R.responseId response `shouldBe` "resp/a? b"
  where
    optIn = Just "responses_multi_agent=v1"
    payload = R.mkBetaCreateResponse
      { R.betaCreateResponseModel = R.Present "m"
      , R.betaCreateResponseInput = R.Present (R.BetaInputParamText "hi") }
    runBeta options header =
      runOperation (R.BetaCreate options payload) methodPost "/v1/responses"
        [("beta", Just "true")] header "{\"input\":\"hi\",\"model\":\"m\"}" status200
    spawnCallId = "\"call_spawn\""

multiAgentResponse :: LBS.ByteString -> LBS.ByteString
multiAgentResponse spawnCallId =
  responseFixtureWithOutput "resp_multi" "completed" $
    "[" <> LBS.fromStrict (BS.intercalate "," [spawnItem (LBS.toStrict spawnCallId),
      spawnOutputItem, childMessageItem, childToolItem]) <> "]"

betaMultiAgentSseSpec :: Spec
betaMultiAgentSseSpec = describe "streamBetaResponse multi-agent provenance over loopback" $
  it "opts in and delivers ordered typed items before a completed response" $ do
    requests <- newIORef (0 :: Int)
    observed <- newIORef []
    prefixSeen <- newEmptyMVar
    let app req respond = do
          modifyIORef' requests (+ 1)
          body <- Wai.strictRequestBody req
          let headers = Wai.requestHeaders req
              valid = and
                [ Wai.requestMethod req == methodPost
                , Wai.rawPathInfo req == "/v1/responses"
                , Wai.queryString req == [("beta", Just "true")]
                , lookup "OpenAI-Beta" headers == Just "responses_multi_agent=v1"
                , lookup hAccept headers == Just "text/event-stream"
                , lookup hContentType headers == Just "application/json"
                , lookup hAuthorization headers == Just "Bearer fixture-key"
                , decode body == Just (object
                    ["model" .= String "fixture-model", "input" .= String "hello", "stream" .= True])
                ]
          respond $ if valid
            then replay
            else unexpectedStreamRequest
        replay = Wai.responseStream status200 [(hContentType, "text/event-stream")] $ \write flush -> do
          write (byteString (foldMap frame (provenanceEvents "")))
          flush
          await "beta provenance callback before completion" prefixSeen
          write (byteString (frame terminal))
        outputItems = BS.intercalate "," [spawnItem "\"call_spawn\"", spawnOutputItem, childToolItem]
        snapshotBody = responseFixtureWithOutput "resp_multi" "completed" (LBS.fromStrict ("[" <> outputItems <> "]"))
        terminal = "{\"type\":\"response.completed\",\"sequence_number\":4,\"response\":" <> LBS.toStrict snapshotBody <> "}"
    result <- withLoopbackClient app $ \client ->
      streamBetaResponse client R.MultiAgentV1 typedBetaCreate $ \event -> do
        modifyIORef' observed (event :)
        when (R.betaEventSequence event == Just 3) (void (tryPutMVar prefixSeen ()))
    events <- reverse <$> readIORef observed
    case (events, result) of
      ([R.BetaStreamOutputItemDone spawn, R.BetaStreamOutputItemDone outputEvent,
        R.BetaStreamOutputItemDone tool], Right (R.Finished response)) -> do
          let items = [spawn, outputEvent, tool]
          expectProvenance items
          R.betaResponseId response `shouldBe` "resp_multi"
          R.betaResponseOutput response `shouldBe` map R.betaResponseOutputItemDoneEventItem items
      other -> expectationFailure ("Unexpected beta SSE replay: " ++ show other)
    readIORef requests `shouldReturn` 1

httpSequenceSpec :: Spec
httpSequenceSpec = describe "typed Responses HTTP sequences over loopback" $ do
  it "follows stable input cursors to a nonempty final page" $
    checkTraversal [] Nothing
      (R.ListInputs "resp/a? b")
      (\page -> (R.responseItemListHasMore page, R.responseItemListLastId page, toJSON (R.responseItemListData page)))
  it "follows beta input cursors and retains the opt-in on every page" $
    checkTraversal betaQuery betaHeader
      (R.BetaListInputs R.MultiAgentV1 "resp/a? b")
      (\page -> (R.betaResponseItemListHasMore page, R.betaResponseItemListLastId page, toJSON (R.betaResponseItemListData page)))
  it "creates, retrieves, cancels and deletes a stable response by its returned ID" $
    checkLifecycle [] Nothing (R.Create (R.textCreate "m" "hi"))
      (\rid -> R.Retrieve rid R.retrieveDefaults) R.Cancel R.Delete
      (\response -> (R.responseId response, statusValue (R.responseStatus response)))
  it "preserves the beta opt-in across the full cancellation and deletion sequence" $
    checkLifecycle betaQuery betaHeader (R.BetaCreate R.MultiAgentV1 betaCreate)
      (\rid -> R.BetaRetrieve R.MultiAgentV1 rid R.retrieveDefaults)
      (R.BetaCancel R.MultiAgentV1) (R.BetaDelete R.MultiAgentV1)
      (\response -> (R.betaResponseId response, statusValue (R.betaResponseStatus response)))
  where
    betaQuery = [("beta", Just "true")]
    betaHeader = Just "responses_multi_agent=v1"
    betaCreate = R.mkBetaCreateResponse
      { R.betaCreateResponseModel = R.Present "m", R.betaCreateResponseInput = R.Present (R.BetaInputParamText "hi") }

checkTraversal :: FromJSON page
               => Query -> Maybe ByteString -> (R.ListOptions -> R.Request page event)
               -> (page -> (Bool, Text, Value)) -> Expectation
checkTraversal query betaHeader request project = do
  size <- maybe (fail "invalid pagination fixture size") pure (R.pageSize 1)
  let options = R.listDefaults { R.limit = R.Present size, R.order = R.Present R.Ascending }
      step cursor itemId more =
        OperationStep methodGet "/v1/responses/resp%2Fa%3F%20b/input_items"
          (query ++ [("limit", Just "1"), ("order", Just "asc")] ++ cursor)
          betaHeader "" status200 (pageFixture itemId more)
      steps = [ step [] "item+ /?" True
              , step [("after", Just "item+ /?")] "item&two" True
              , step [("after", Just "item&two")] "final" False ]
      fetchPages client opts = do
        result <- executeResponseRequest client (request opts) >>= requireSuccess
        let (more, cursor, items) = project result
        rest <- if more
          then fetchPages client opts { R.after = R.Present cursor }
          else pure []
        pure ((more, cursor, items) : rest)
  withOperations steps (\client -> fetchPages client options) `shouldReturn`
    [(True, "item+ /?", itemFixture "item+ /?"), (True, "item&two", itemFixture "item&two"),
     (False, "final", itemFixture "final")]

checkLifecycle :: (FromJSON response, Show response)
               => Query -> Maybe ByteString -> R.Request response createEvent
               -> (Text -> R.Request response retrieveEvent) -> (Text -> R.Request response cancelEvent)
               -> (Text -> R.Request R.DeletedResponse deleteEvent)
               -> (response -> (Text, Value)) -> Expectation
checkLifecycle query betaHeader create retrieve cancel delete project =
  withOperations steps $ \client -> do
    created <- executeResponseRequest client create >>= requireSuccess
    let (rid, initial) = project created
    (rid, initial) `shouldBe` ("resp/a? b", String "queued")
    let expectState operation state = do
          response <- executeResponseRequest client operation >>= requireSuccess
          project response `shouldBe` (rid, String state)
    expectState (retrieve rid) "in_progress"
    cancelled <- executeResponseRequest client (cancel rid) >>= requireSuccess
    project cancelled `shouldBe` (rid, String "cancelled")
    expectState (retrieve rid) "cancelled"
    deleted <- executeResponseRequest client (delete rid) >>= requireSuccess
    (R.deletedResponseId deleted, R.deletedResponseDeleted deleted) `shouldBe` (rid, True)
    missing <- executeResponseRequest client (retrieve rid)
    case missing of
      Left err -> err `shouldBe` ApiError 404 (Just "req_matrix")
        (Just (ServiceError (Just "response_not_found") "gone"))
      Right response -> expectationFailure ("retrieved deleted response: " ++ show response)
  where
    resource = "/v1/responses/resp%2Fa%3F%20b"
    step verb route sent status reply = OperationStep verb route query betaHeader sent status reply
    steps =
      [ step methodPost "/v1/responses" "{\"model\":\"m\",\"input\":\"hi\"}" status200 (responseFixture "queued")
      , step methodGet resource "" status200 (responseFixture "in_progress")
      , step methodPost (resource <> "/cancel") "" status200 (responseFixture "cancelled")
      , step methodGet resource "" status200 (responseFixture "cancelled")
      , step methodDelete resource "" status200 "{\"object\":\"response.deleted\",\"id\":\"resp/a? b\",\"deleted\":true}"
      , step methodGet resource "" status404 "{\"error\":{\"code\":\"response_not_found\",\"message\":\"gone\"}}"
      ]

statusValue :: ToJSON a => R.Optional a -> Value
statusValue (R.Present status) = toJSON status
statusValue R.Omitted = toJSON (Nothing :: Maybe Bool)

requireSuccess :: Either ClientError a -> IO a
requireSuccess = either (fail . show) pure

itemFixture :: Text -> Value
itemFixture itemId = toJSON
  [object ["type" .= String "message", "id" .= itemId, "role" .= String "user",
           "content" .= [object ["type" .= String "input_text", "text" .= String "hi"]]]]

pageFixture :: Text -> Bool -> LBS.ByteString
pageFixture itemId more = encode $ object
  ["object" .= String "list", "first_id" .= itemId, "last_id" .= itemId,
   "has_more" .= more, "data" .= itemFixture itemId]

responseFixture :: LBS.ByteString -> LBS.ByteString
responseFixture status = responseFixtureWithOutput "resp/a? b" status "[]"

responseFixtureWithOutput :: LBS.ByteString -> LBS.ByteString -> LBS.ByteString -> LBS.ByteString
responseFixtureWithOutput fixtureId status outputItems =
  "{\"object\":\"response\",\"id\":\"" <> fixtureId <> "\",\"status\":\"" <> status <> "\","
  <> "\"access_programs\":null,\"created_at\":1,\"error\":null,\"incomplete_details\":null,"
  <> "\"instructions\":null,\"output\":" <> outputItems <> ",\"parallel_tool_calls\":true,\"model\":\"m\","
  <> "\"tools\":[],\"metadata\":{},\"tool_choice\":\"auto\",\"temperature\":1,\"top_p\":1}"

finalPage :: LBS.ByteString
finalPage = "{\"object\":\"list\",\"data\":[],\"has_more\":false,\"first_id\":\"\",\"last_id\":\"\"}"

compactFixture :: LBS.ByteString
compactFixture =
  "{\"object\":\"response.compaction\",\"id\":\"cmp_local\",\"safety_identifier\":null,\"output\":[],\"created_at\":1,"
  <> "\"usage\":{\"input_tokens\":3,\"input_tokens_details\":{\"cached_tokens\":0,\"cache_write_tokens\":0},"
  <> "\"output_tokens\":1,\"output_tokens_details\":{\"reasoning_tokens\":0},\"total_tokens\":4}}"

sseContinuationSpec :: Spec
sseContinuationSpec = describe "SSE cancellation and resume over loopback" $ do
  it "propagates caller cancellation and closes an in-flight SSE connection" $ do
    callback <- newEmptyMVar
    disconnected <- newEmptyMVar
    finished <- newEmptyMVar
    requests <- newIORef (0 :: Int)
    let app req respond = do
          modifyIORef' requests (+ 1)
          valid <- isStreamCreate req
          respond $ if valid then Wai.responseRaw (peer disconnected) unexpectedStreamRequest
                             else unexpectedStreamRequest
        consume client = streamResponse client (TextRequest "fixture-model" "hello")
          (\item -> void (tryPutMVar callback item))
    withLoopbackClient app $ \client ->
      bracket (forkFinally (consume client) (void . tryPutMVar finished)) killThread $ \worker -> do
        await "first SSE delta" callback `shouldReturn` TextDelta "part"
        killThread worker
        result <- await "cancelled stream to exit" finished
        case result of
          Left exception -> fromException exception `shouldBe` Just ThreadKilled
          Right value -> expectationFailure ("cancelled stream returned: " ++ show value)
        await "peer to observe connection close" disconnected `shouldReturn` True
    readIORef requests `shouldReturn` 1
  it "resumes with GET strictly after the last observed sequence" $
    checkResume resumeCompletion (Right (Response "resp/resume" Completed []))
  it "reports interruption when the resumed stream also ends before a terminal event" $
    checkResume mempty (Left (StreamFailure Interrupted))
  where
    peer disconnected readPeer send = do
      void $ send ("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
         <> "data: {\"type\":\"response.output_text.delta\",\"delta\":\"part\",\"sequence_number\":7}\n\n")
      -- Keep the response open. EOF here comes from the client closing its socket.
      extra <- readPeer
      void (tryPutMVar disconnected (BS.null extra))

resumeCompletion :: Builder
resumeCompletion = byteString (terminalFrameBytes "completed" "resp/resume")

await :: String -> MVar a -> IO a
await label signal = do
  result <- timeout 5000000 (takeMVar signal)
  maybe (fail ("timed out waiting for " ++ label)) pure result

checkResume :: Builder -> Either ClientError Response -> Expectation
checkResume ending expected = do
  requests <- newIORef []
  initialEvents <- newIORef []
  resumedEvents <- newIORef []
  let first = FunctionCallArgumentsDelta (R.mkResponseFunctionCallArgumentsDeltaEvent "item_fn" 0 7 "{")
      next = FunctionCallArgumentsDelta (R.mkResponseFunctionCallArgumentsDeltaEvent "item_fn" 0 8 "}")
      app req respond = do
        let actual = (Wai.requestMethod req, Wai.rawPathInfo req, Wai.queryString req)
        modifyIORef' requests (actual :)
        case actual of
          (verb, _, _) | verb == methodPost -> do
            valid <- isStreamCreate req
            respond $ if valid then eventStream firstFrame else unexpectedStreamRequest
          _ -> do
            payload <- Wai.strictRequestBody req
            let headers = Wai.requestHeaders req
                valid = actual == resumeRequest && LBS.null payload
                  && lookup hAuthorization headers == Just "Bearer fixture-key"
                  && lookup hAccept headers == Just "text/event-stream"
                  && lookup "Last-Event-ID" headers == Nothing
            respond $ if valid then eventStream (nextFrame <> ending) else unexpectedStreamRequest
  withLoopbackClient app $ \client -> do
    streamResponse client (TextRequest "fixture-model" "hello") (\event -> modifyIORef' initialEvents (event :))
      `shouldReturn` Left (StreamFailure Interrupted)
    events <- readIORef initialEvents
    events `shouldBe` [first]
    cursor <- case events of
      [FunctionCallArgumentsDelta event] -> pure (R.responseFunctionCallArgumentsDeltaEventSequenceNumber event)
      _ -> fail "expected one typed tool delta with a checkpoint"
    let opts = R.retrieveDefaults { R.startingAfter = R.Present cursor, R.includeObfuscation = R.Present False }
    retrieveResponseStream client "resp/resume" opts (\event -> modifyIORef' resumedEvents (event :))
      `shouldReturn` expected
    readIORef resumedEvents `shouldReturn` [next]
  (reverse <$> readIORef requests) `shouldReturn` [(methodPost, "/v1/responses", []), resumeRequest]
  where
    resumeRequest = (methodGet, "/v1/responses/resp%2Fresume",
      [("stream", Just "true"), ("starting_after", Just "7"), ("include_obfuscation", Just "false")])
    eventStream frames = Wai.responseStream status200 [(hContentType, "text/event-stream")] $ \write flush ->
      write frames >> flush
    firstFrame = "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"item_fn\","
              <> "\"output_index\":0,\"sequence_number\":7,\"delta\":\"{\"}\n\n"
    nextFrame = "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"item_fn\","
             <> "\"output_index\":0,\"sequence_number\":8,\"delta\":\"}\"}\n\n"

isStreamCreate :: Wai.Request -> IO Bool
isStreamCreate req = do
  payload <- Wai.strictRequestBody req
  pure $ Wai.requestMethod req == methodPost && Wai.rawPathInfo req == "/v1/responses"
    && null (Wai.queryString req)
    && lookup hAuthorization (Wai.requestHeaders req) == Just "Bearer fixture-key"
    && decode payload == Just (object ["model" .= String "fixture-model", "input" .= String "hello", "stream" .= True])

unexpectedStreamRequest :: Wai.Response
unexpectedStreamRequest = Wai.responseLBS status400 [] "unexpected streaming request"

transportRecoverySpec :: Spec
transportRecoverySpec = describe "HTTP transport failures over loopback" $ do
  forM_ createCalls $ \(label, send) ->
    it ("does not replay " ++ label ++ " after the peer consumes it on a reused connection") $
      checkCreateNotReplayed send
  it "returns a rate limit without retrying a create, even with Retry-After" $ do
    requests <- newIORef (0 :: Int)
    let app req respond = do
          _ <- Wai.strictRequestBody req
          modifyIORef' requests (+ 1)
          respond (Wai.responseLBS status429 [(hRetryAfter, "1"), ("x-request-id", "req_limited")]
            "{\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"try later\"}}")
    withLoopbackClient app $ \client ->
      createDetailed client textRequest `shouldReturn`
        Left (ApiError 429 (Just "req_limited") (Just (ServiceError (Just "rate_limit_exceeded") "try later")))
    readIORef requests `shouldReturn` 1
  it "redacts a reflected bearer key while retaining the 429 and request ID" $ do
    requests <- newIORef (0 :: Int)
    let app req respond = do
          _ <- Wai.strictRequestBody req
          modifyIORef' requests (+ 1)
          let auth = lookup hAuthorization (Wai.requestHeaders req)
          case auth of
            Just header | header == "Bearer fixture-key" ->
              respond (Wai.responseLBS status429 [("x-request-id", "req_limited")]
                (encode (object ["error" .= object
                  ["code" .= String "rate_limit_exceeded", "message" .= TE.decodeUtf8 header]])))
            _ -> respond (Wai.responseLBS status400 [] "missing fixture credential")
    result <- withLoopbackClient app (\client -> createDetailed client textRequest)
    show result `shouldNotSatisfy` isInfixOf "fixture-key"
    result `shouldBe` Left (ApiError 429 (Just "req_limited")
      (Just (ServiceError (Just "rate_limit_exceeded") "")))
    readIORef requests `shouldReturn` 1
  it "times out waiting for response headers, closes the connection and lets the next call succeed" $
    checkStalledConnection "" $ \client ->
      createDetailed client textRequest `shouldReturn` Left TransportError
  it "times out on a stalled JSON body and releases the connection" $
    checkStalledConnection "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nContent-Type: application/json\r\n\r\n{" $ \client ->
      createDetailed client textRequest `shouldReturn` Left TransportError
  it "times out after a provisional SSE delta, closes the connection and returns no completion" $ do
    events <- newIORef []
    checkStalledConnection (sseHeaders <> provisionalFrame) $ \client ->
      streamResponse client textRequest (\event -> modifyIORef' events (event :))
        `shouldReturn` Left TransportError
    readIORef events `shouldReturn` [TextDelta "part"]
  it "fails after a mid-body disconnect and uses a fresh connection for the next explicit call" $ do
    requests <- newIORef []
    events <- newIORef []
    let app req respond = do
          _ <- Wai.strictRequestBody req
          index <- atomicModifyIORef' requests (\seen -> (Wai.remoteHost req : seen, length seen))
          respond $ if index == 0 then Wai.responseRaw truncated unexpectedStreamRequest
                                   else Wai.responseLBS status200 [] successBody
        truncated _ writePeer = writePeer $
          "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 1024\r\n\r\n" <> provisionalFrame
    withLoopbackClient app $ \client -> do
      streamResponse client textRequest (\event -> modifyIORef' events (event :))
        `shouldReturn` Left TransportError
      readIORef events `shouldReturn` [TextDelta "part"]
      createResponse client textRequest `shouldReturn` Right (TextResponse "resp_local" ["first", "second"])
    seen <- readIORef requests
    case seen of
      [fresh, closed] -> fresh `shouldSatisfy` (/= closed)
      other -> expectationFailure ("expected exactly two explicit requests, got " ++ show other)
  it "closes an unfinished HTTP body after receiving a complete SSE terminal event" $
    checkStalledConnection (sseHeaders <> terminalFrame) $ \client ->
      streamResponse client textRequest (\_ -> expectationFailure "unexpected provisional event")
        `shouldReturn` Right (Response "resp_local" Completed [])

textRequest :: TextRequest
textRequest = TextRequest "fixture-model" "hello"

createCalls :: [(String, Client -> IO (Either ClientError ()))]
createCalls = jsonCreateCalls ++
  [ ("SSE create", \client -> fmap void (streamResponse client textRequest (\_ -> pure ()))) ]

jsonCreateCalls :: [(String, Client -> IO (Either ClientError ()))]
jsonCreateCalls =
  [ ("legacy create", \client -> fmap void (createResponse client textRequest))
  , ("detailed create", \client -> fmap void (createDetailed client textRequest))
  , ("typed stable create", \client -> fmap void (executeResponseRequest client (R.Create (R.textCreate "fixture-model" "hello"))))
  , ("typed beta create", \client -> fmap void (executeResponseRequest client (R.BetaCreate R.Beta betaCreate)))
  ]
  where
    betaCreate = R.mkBetaCreateResponse
      { R.betaCreateResponseModel = R.Present "fixture-model"
      , R.betaCreateResponseInput = R.Present (R.BetaInputParamText "hello") }

checkCreateNotReplayed :: (Client -> IO (Either ClientError ())) -> Expectation
checkCreateNotReplayed send = do
  requests <- newIORef []
  let app req respond = do
        payload <- Wai.strictRequestBody req
        let actual = (Wai.remoteHost req, Wai.requestMethod req, Wai.rawPathInfo req, payload)
        index <- atomicModifyIORef' requests (\seen -> (actual : seen, length seen))
        respond $ case index of
          1 -> Wai.responseRaw (\_ _ -> pure ()) unexpectedStreamRequest
          _ -> Wai.responseLBS status200 [(hContentType, "application/json")] successBody
      -- Opt into every library retry to expose pooled replay deterministically.
      settings = HTTP.defaultManagerSettings { HTTP.managerRetryableException = const True }
  result <- timeout 5000000 $ withLoopbackSettings settings app $ \client -> do
    createResponse client textRequest `shouldReturn` Right (TextResponse "resp_local" ["first", "second"])
    send client `shouldReturn` Left TransportError
    createResponse client textRequest `shouldReturn` Right (TextResponse "resp_local" ["first", "second"])
  result `shouldBe` Just ()
  seen <- reverse <$> readIORef requests
  case seen of
    [(warm, _, _, _), (failed, verb, route, body), (fresh, _, _, _)] -> do
      failed `shouldBe` warm
      fresh `shouldSatisfy` (/= failed)
      (verb, route) `shouldBe` (methodPost, "/v1/responses")
      (decode body :: Maybe Value) `shouldSatisfy` maybe False (const True)
    other -> expectationFailure ("expected exactly three requests including the two explicit controls, got " ++ show other)

sseRoutes :: [(String, Client -> IO () -> IO (Either ClientError ()))]
sseRoutes = [(label, \client emit -> fmap void (send client emit)) | (label, send) <- terminalRoutes]

-- Retain terminal kind and identity for assertions across the three public representations.
terminalRoutes :: [(String, Client -> IO () -> IO (Either ClientError (Text, Text)))]
terminalRoutes =
  [ ("legacy create", \c cb -> fmap (fmap legacy) $ streamResponse c textRequest (const cb))
  , ("legacy retrieve", \c cb -> fmap (fmap legacy) $ retrieveResponseStream c "r" R.retrieveDefaults (const cb))
  , ("stable create", \c cb -> fmap (fmap stable) $ streamTypedResponse c (R.textCreate "m" "hi") (const cb))
  , ("stable retrieve", \c cb -> fmap (fmap stable) $ retrieveTypedResponseStream c "r" R.retrieveDefaults (const cb))
  , ("beta create", \c cb -> fmap (fmap beta) $ streamBetaResponse c R.Beta betaPayload (const cb))
  , ("beta retrieve", \c cb -> fmap (fmap beta) $ retrieveBetaResponseStream c R.Beta "r" R.retrieveDefaults (const cb))
  ]
  where
    legacy response = (kind, identifier response)
      where
        kind = case outcome response of
          Completed -> "completed"
          Failed _ -> "failed"
          Incomplete _ -> "incomplete"
          OtherStatus status -> status
    stable = terminal R.responseId R.responseErrorEventMessage
    beta = terminal R.betaResponseId R.betaResponseErrorEventMessage
    terminal rid message value = case value of
      R.Finished response -> ("completed", rid response)
      R.Partial response -> ("incomplete", rid response)
      R.Unsuccessful response -> ("failed", rid response)
      R.StreamingError err -> ("error", message err)
    betaPayload = R.mkBetaCreateResponse
      { R.betaCreateResponseModel = R.Present "m", R.betaCreateResponseInput = R.Present (R.BetaInputParamText "hi") }

httpErrorBodySpec :: Spec
httpErrorBodySpec = describe "HTTP error body precedence over loopback" $
  forM_ routes $ \(label, call) -> describe label $ do
    let expected details = if label == "legacy create"
          then HttpError 429 else ApiError 429 (Just "req_limited") details
        check response failure = do
          requests <- newIORef (0 :: Int)
          releases <- newIORef (0 :: Int)
          let app req respond = do
                _ <- Wai.strictRequestBody req
                modifyIORef' requests (+ 1)
                respond response
              settings = HTTP.defaultManagerSettings
                { HTTP.managerResponseTimeout = HTTP.responseTimeoutMicro 250000
                , HTTP.managerModifyResponse = \res -> pure res
                    { Internal.responseClose' = Internal.ResponseClose $
                        modifyIORef' releases (+ 1) >> HTTP.responseClose res } }
          timeout 5000000 (withLoopbackSettings settings app call) `shouldReturn` Just (Left failure)
          readIORef requests `shouldReturn` 1
          readIORef releases `shouldReturn` 1
        complete = Wai.responseLBS status429 [("x-request-id", "req_limited")]
        -- Even a parseable prefix is incomplete until the HTTP body ends cleanly.
        partial = "HTTP/1.1 429 Too Many Requests\r\nx-request-id: req_limited\r\nContent-Length: 1024\r\n\r\n" <> envelope
    it "decodes a complete service error" $
      check (complete (LBS.fromStrict envelope)) (expected (Just (ServiceError Nothing "slow down")))
    it "omits a reflected key in the request ID and decoded service code" $
      check (Wai.responseLBS status429 [("x-request-id", "req-fixture-key")]
        "{\"error\":{\"code\":\"fixture-\\u006bey\",\"message\":\"slow down\"}}")
        (if label == "legacy create" then HttpError 429
         else ApiError 429 Nothing (Just (ServiceError Nothing "slow down")))
    it "retains headers on malformed JSON" $
      check (complete "{") (expected Nothing)
    it "retains headers after premature EOF" $
      check (Wai.responseRaw (\_ write -> write partial) unexpectedStreamRequest) (expected Nothing)
    it "retains headers when the error body stalls" $
      check (Wai.responseRaw (\readPeer write -> write partial >> void readPeer) unexpectedStreamRequest) (expected Nothing)
    it "reports transport failure before headers and releases the connection" $
      checkStalledConnection "" $ \client -> call client `shouldReturn` Left TransportError
  where
    envelope = "{\"error\":{\"message\":\"slow down\"}}"
    routes = jsonCreateCalls ++
      [ ("SSE " ++ label, \client -> send client (expectationFailure "event on HTTP error"))
      | (label, send) <- sseRoutes ]

redactionSpec :: Spec
redactionSpec = describe "SSE diagnostic redaction over loopback" $ do
  forM_ terminalRoutes $ \(label, call) ->
    it (label ++ " delivers the provisional event and redacts the terminal message") $
      withLoopbackClient (app reflected) $ \client -> do
        seen <- newIORef (0 :: Int)
        result <- call client (modifyIORef' seen (+1))
        readIORef seen `shouldReturn` 1
        result `shouldBe` if label `elem` ["legacy create", "legacy retrieve"]
          then Left (StreamFailure (ServiceEvent (ServiceError (Just "server_error") "")))
          else Right ("error", "")
  forM_ [("stable", stable), ("beta", beta)] $ \(label, run) ->
    forM_ [("safe", "later", "invalid", "model"), ("reflected", "later", "fixture-key", "p:fixture-key")] $
      \(scenario, msg, code, param) ->
        it (label ++ " preserves safe diagnostic fields and partial output with " ++ scenario ++ " details") $ do
          let unsafe = scenario == "reflected"
              text = String
              agent = object ["agent_name" .= text "worker"]
              fields = ["type" .= text "error", "message" .= text msg, "sequence_number" .= (2 :: Int)]
              wire = fields ++ ["code" .= text code, "param" .= text param, "agent" .= agent,
                                "extension" .= [text "safe", text (if unsafe then "fixture-key" else "value")]]
                     ++ ["fixture-key-name" .= True | unsafe]
              expected = fields ++ ["code" .= optional code, "param" .= optional param, "agent" .= agent,
                                   "extension" .= [text "safe", text (if unsafe then "" else "value")]]
              optional val = if unsafe then Nothing else Just val
          withLoopbackClient (app (LBS.toStrict (encode (object wire)))) $ \client -> do
            events <- newIORef []
            result <- run client (\event -> modifyIORef' events (++ [event]))
            readIORef events `shouldReturn` [delta]
            result `shouldBe` Right (Just (object expected))
  forM_ [("legacy", legacyFailed), ("stable", stableFailed), ("beta", betaFailed)] $ \(label, run) ->
    forM_ [("safe", "try again", "try again"), ("reflected", "Bearer fixture-key", "")] $
      \(scenario, wireMessage, expectedMessage) ->
        it (label ++ " keeps partial text and the failed snapshot with a " ++ scenario ++ " message") $ do
          fields <- maybe (fail "invalid snapshot fixture") pure $
            decode (LBS.fromStrict (snapshot "resp_failed" ",\"status\":\"failed\",\"incomplete_details\":null"))
          let diagnostic msg = object ["code" .= String "server_error", "message" .= String msg]
              response = Object (KM.insert "error" (diagnostic wireMessage) fields)
              terminal = object ["type" .= String "response.failed", "sequence_number" .= (2 :: Int), "response" .= response]
          withLoopbackClient (app (LBS.toStrict (encode terminal))) $ \client -> do
            events <- newIORef []
            result <- run client (\event -> modifyIORef' events (++ [event]))
            readIORef events `shouldReturn` [String "partial"]
            result `shouldBe` Right (Just ("resp_failed", diagnostic expectedMessage))
  where
    delta = object ["type" .= String "response.output_text.delta", "sequence_number" .= (1 :: Int),
                    "item_id" .= String "i", "output_index" .= (0 :: Int), "content_index" .= (0 :: Int),
                    "logprobs" .= ([] :: [Value]), "delta" .= String "partial"]
    legacyFailed client emit = fmap (fmap legacy) $
      retrieveResponseStream client "r" R.retrieveDefaults $ \event -> case event of
        TextDelta txt -> emit (String txt)
        _ -> expectationFailure "expected text delta"
    legacy response = case outcome response of
      Failed (Just err) -> Just (identifier response, object ["code" .= errorCode err, "message" .= errorMessage err])
      _ -> Nothing
    stableFailed client emit = fmap (fmap (failed R.responseId R.responseError)) $
      retrieveTypedResponseStream client "r" R.retrieveDefaults (emitDelta emit . toJSON)
    betaFailed client emit = fmap (fmap (failed R.betaResponseId R.betaResponseError)) $
      retrieveBetaResponseStream client R.Beta "r" R.retrieveDefaults (emitDelta emit . toJSON)
    emitDelta emit (Object fields) | Just txt <- KM.lookup "delta" fields = emit txt
    emitDelta _ _ = expectationFailure "expected text delta"
    failed rid diagnostic (R.Unsuccessful response) = Just (rid response, toJSON (diagnostic response))
    failed _ _ _ = Nothing
    reflected = "{\"type\":\"error\",\"message\":\"Bearer fixture-\\u006bey\",\"code\":\"server_error\",\"param\":null,\"sequence_number\":2}"
    app terminal req respond = do
      void (Wai.strictRequestBody req)
      respond (Wai.responseLBS status200 [(hContentType, "text/event-stream")]
                 (LBS.fromStrict (frame (LBS.toStrict (encode delta)) <> frame terminal)))
    stable client emit = fmap (fmap problem) $
      retrieveTypedResponseStream client "r" R.retrieveDefaults (emit . toJSON)
    beta client emit = fmap (fmap problem) $
      retrieveBetaResponseStream client R.Beta "r" R.retrieveDefaults (emit . toJSON)
    problem (R.StreamingError err) = Just (toJSON err)
    problem _ = Nothing

framingSpec :: Spec
framingSpec = describe "SSE wire framing" $
  forM_ sseRoutes $ \(name, call) -> describe name $ do
    let verify body = checkStalledConnection (sseHeaders <> body) $ \client -> do
          delivered <- newIORef (0 :: Int)
          shouldReturn (call client (modifyIORef' delivered (+1))) (Right ())
          shouldReturn (readIORef delivered) 1
        delta = frame "{\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"item_id\":\"i\",\"output_index\":0,\"content_index\":0,\"logprobs\":[],\"delta\":\"first\"}"
        bodyLF = delta <> terminalFrame
    it "delivers the first event after a UTF-8 BOM" $ verify ("\xef\xbb\xbf" <> bodyLF)
    it "dispatches CR-only frames while the peer stays open" $
      verify (BS.map (\w -> if w == 10 then 13 else w) bodyLF)

callbackFailureSpec :: Spec
callbackFailureSpec = describe "SSE callback exception ownership" $
  forM_ sseRoutes $ \(name, call) -> describe name $ do
    it "propagates the caller's HTTP exception" $
      check HTTP.defaultManagerSettings call $ \run -> shouldThrow (run (throwIO (HTTP.InvalidUrlException "caller-url" "callback-marker"))) $
        \e -> case e of
          HTTP.InvalidUrlException url reason -> (url, reason) == ("caller-url", "callback-marker")
          _ -> False
    it "preserves the caller exception when cleanup also throws" $
      check closeFailureSettings call $ \run -> shouldThrow (run (throwIO (userError "primary-callback")))
        (== userError "primary-callback")
    it "propagates an ordinary caller exception" $
      check HTTP.defaultManagerSettings call $ \run -> shouldThrow (run (throwIO (userError "callback-marker"))) (== userError "callback-marker")
    it "propagates cancellation during delivery" $
      check HTTP.defaultManagerSettings call $ \run -> do
        entered <- newEmptyMVar
        blocked <- newEmptyMVar
        cancelAfterEntry entered (run (void (tryPutMVar entered ()) >> takeMVar blocked))
  where
    delta seqNo = frame ("{\"type\":\"response.output_text.delta\",\"sequence_number\":" <> seqNo
      <> ",\"item_id\":\"item\",\"output_index\":0,\"content_index\":0,\"logprobs\":[],\"delta\":\"part\"}")
    closeFailureSettings = HTTP.defaultManagerSettings { HTTP.managerModifyResponse = \res ->
      pure $ if lookup hContentType (HTTP.responseHeaders res) == Just "text/event-stream"
        then res { Internal.responseClose' = Internal.ResponseClose $ do
                     HTTP.responseClose res
                     throwIO (HTTP.InvalidUrlException "close-hook" "secondary") }
        else res }
    check settings call assertion = checkStalledWith settings (sseHeaders <> delta "1" <> delta "2") $ \client -> do
      delivered <- newIORef (0 :: Int)
      _ <- assertion (\action -> call client (modifyIORef' delivered (+1) >> action))
      shouldReturn (readIORef delivered) 1

data PlainStop = PlainStop deriving (Eq, Show)
instance Exception PlainStop

data RegisteredStop = RegisteredStop deriving (Eq, Show)
instance Exception RegisteredStop where
  toException = asyncExceptionToException
  fromException = asyncExceptionFromException

cleanupPrecedenceSpec :: Spec
cleanupPrecedenceSpec = describe "HTTP cleanup failure precedence" $ do
  let limited = Wai.responseLBS status429 [("x-request-id", "req_cleanup")]
        "{\"error\":{\"message\":\"slow down\"}}"
      apiError = ApiError 429 (Just "req_cleanup") (Just (ServiceError Nothing "slow down"))
      cleanupError = HTTP.InvalidUrlException "close-hook" "secondary"
      failingClose = throwIO cleanupError
      streamBody bytes = Wai.responseLBS status200 [(hContentType, "text/event-stream")] (LBS.fromStrict bytes)
      event = frame "{\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"item_id\":\"item\",\"output_index\":0,\"content_index\":0,\"logprobs\":[],\"delta\":\"part\"}"
      noEvent = expectationFailure "unexpected SSE callback"
  it "keeps the typed service error and request ID" $
    withCloseHook limited failingClose $ \client ->
      executeResponseRequest client (R.Create (R.textCreate "m" "hi")) `shouldReturn` Left apiError
  it "reports an HTTP cleanup failure after JSON success" $
    withCloseHook (Wai.responseLBS status200 [] successBody) failingClose $ \client ->
      createResponse client textRequest `shouldReturn` Left TransportError
  it "keeps the service error when a custom hook throws an IO exception" $
    withCloseHook limited (throwIO (userError "close failed")) $ \client ->
      createDetailed client textRequest `shouldReturn` Left apiError
  it "propagates a custom hook's IO exception after success" $
    withCloseHook (Wai.responseLBS status200 [] successBody) (throwIO (userError "close failed")) $ \client ->
      createResponse client textRequest `shouldThrow` (== userError "close failed")
  it "propagates cancellation arriving during release of a service failure" $ do
    entered <- newEmptyMVar
    blocked <- newEmptyMVar
    withCloseHook limited (void (tryPutMVar entered ()) >> takeMVar blocked) $ \client ->
      cancelAfterEntry entered (createDetailed client textRequest)
  let checkCustom response interrupt expected = do
        entered <- newEmptyMVar
        blocked <- newEmptyMVar
        withCloseHook response (void (tryPutMVar entered ()) >> takeMVar blocked) $ \client -> do
          finished <- newEmptyMVar
          bracket (forkFinally (createDetailed client textRequest) (void . tryPutMVar finished)) killThread $ \worker -> do
            await "blocked close hook" entered
            throwTo worker interrupt
            actual <- await "close interruption outcome" finished
            either (Left . fromException) (Right . void) actual `shouldBe` expected
      success = Wai.responseLBS status200 [] (responseFixture "completed")
  it "propagates registered custom cancellation during release after failure" $
    checkCustom limited RegisteredStop (Left (Just RegisteredStop))
  it "preserves the service error when a plain custom exception interrupts release" $
    checkCustom limited PlainStop (Right (Left apiError) :: Either (Maybe PlainStop) (Either ClientError ()))
  it "propagates a plain custom exception during release after success" $
    checkCustom success PlainStop (Left (Just PlainStop))
  it "propagates registered custom cancellation during release after success" $
    checkCustom success RegisteredStop (Left (Just RegisteredStop))
  forM_ terminalRoutes $ \(label, call) -> describe label $ do
    forM_ [("failed", "failed"), ("incomplete", "incomplete")] $ \(kind, expected) ->
      it ("keeps the " ++ show kind ++ " terminal when release fails") $
        withCloseHook (streamBody (terminalFrameBytes kind "resp_cleanup")) failingClose $ \client ->
          call client noEvent `shouldReturn` Right (expected, "resp_cleanup")
    it "keeps the service-error event when release fails" $ do
      let bytes = frame "{\"type\":\"error\",\"code\":\"server_error\",\"param\":null,\"sequence_number\":1,\"message\":\"try later\"}"
          expected = if label `elem` ["legacy create", "legacy retrieve"]
            then Left (StreamFailure (ServiceEvent (ServiceError (Just "server_error") "try later")))
            else Right ("error", "try later")
      withCloseHook (streamBody bytes) failingClose $ \client -> call client noEvent `shouldReturn` expected
  forM_ sseRoutes $ \(label, call) -> describe label $ do
    it "keeps the interrupted-stream result on clean EOF without a terminal" $
      withCloseHook (streamBody "") failingClose $ \client ->
        call client noEvent `shouldReturn` Left (StreamFailure Interrupted)
    it "reports the cleanup failure after a successful terminal" $
      withCloseHook (streamBody terminalFrame) failingClose $ \client ->
        call client noEvent `shouldReturn` Left TransportError
    it "preserves the caller's HTTP exception when cleanup throws" $
      withCloseHook (streamBody event) failingClose $ \client ->
        call client (throwIO (HTTP.InvalidUrlException "caller" "primary")) `shouldThrow` \err ->
          case err of
            HTTP.InvalidUrlException url reason -> (url, reason) == ("caller", "primary")
            _ -> False
    it "preserves caller cancellation when cleanup throws" $ do
      entered <- newEmptyMVar
      blocked <- newEmptyMVar
      withCloseHook (streamBody event) failingClose $ \client ->
        cancelAfterEntry entered (call client (void (tryPutMVar entered ()) >> takeMVar blocked))

-- Count the actual peer request and forward each release to the real close
-- before injecting the secondary failure.
withCloseHook :: Wai.Response -> IO () -> (Client -> Expectation) -> Expectation
withCloseHook response afterClose check = do
  requests <- newIORef (0 :: Int)
  releases <- newIORef (0 :: Int)
  let app req respond = do
        void (Wai.strictRequestBody req)
        modifyIORef' requests (+ 1)
        respond response
      settings = HTTP.defaultManagerSettings { HTTP.managerModifyResponse = \res ->
        pure res { Internal.responseClose' = Internal.ResponseClose $ do
                     HTTP.responseClose res
                     modifyIORef' releases (+ 1)
                     afterClose } }
  timeout 5000000 (withLoopbackSettings settings app check) `shouldReturn` Just ()
  readIORef requests `shouldReturn` 1
  readIORef releases `shouldReturn` 1

cancelAfterEntry :: MVar () -> IO a -> Expectation
cancelAfterEntry entered action = do
  finished <- newEmptyMVar
  bracket (forkFinally action (void . tryPutMVar finished)) killThread $ \worker -> do
    await "cancellation point" entered
    killThread worker
    result <- await "worker cancellation" finished
    case result of
      Left ex -> fromException ex `shouldBe` Just ThreadKilled
      Right _ -> expectationFailure "cancelled operation returned a result"

checkStalledConnection :: ByteString -> (Client -> Expectation) -> Expectation
checkStalledConnection = checkStalledWith HTTP.defaultManagerSettings

checkStalledWith :: HTTP.ManagerSettings -> ByteString -> (Client -> Expectation) -> Expectation
checkStalledWith baseSettings prefix firstCall = do
  disconnected <- newEmptyMVar
  requests <- newIORef []
  let app req respond = do
        _ <- Wai.strictRequestBody req
        index <- atomicModifyIORef' requests (\seen -> (Wai.remoteHost req : seen, length seen))
        respond $ if index == 0
          then Wai.responseRaw (peer disconnected) unexpectedStreamRequest
          else Wai.responseLBS status200 [(hContentType, "application/json")] successBody
      peer signal readPeer writePeer = do
        if BS.null prefix then pure () else writePeer prefix
        readPeer >>= void . tryPutMVar signal . BS.null
      settings = baseSettings { HTTP.managerResponseTimeout = HTTP.responseTimeoutMicro 250000 }
  result <- timeout 5000000 $ withLoopbackSettings settings app $ \client -> do
    firstCall client
    await "closed timed-out or completed body" disconnected `shouldReturn` True
    createResponse client textRequest `shouldReturn` Right (TextResponse "resp_local" ["first", "second"])
  result `shouldBe` Just ()
  seen <- readIORef requests
  case seen of
    [fresh, closed] -> fresh `shouldSatisfy` (/= closed)
    other -> expectationFailure ("expected one failed or completed request and one explicit follow-up, got " ++ show other)

sseHeaders, provisionalFrame, terminalFrame :: ByteString
sseHeaders = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
provisionalFrame = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"part\"}\n\n"
terminalFrame = terminalFrameBytes "completed" "resp_local"

typedBetaCreate :: R.BetaCreateResponse
typedBetaCreate = R.mkBetaCreateResponse
  { R.betaCreateResponseModel = R.Present "fixture-model"
  , R.betaCreateResponseInput = R.Present (R.BetaInputParamText "hello") }

typedBackgroundWindowSpec :: Spec
typedBackgroundWindowSpec = describe "typed background completion windows" $
  forM_ [("2h", R.BackgroundCompletionWindowEnum2h), ("8h", R.BackgroundCompletionWindowEnum8h)] $ \(label, window) -> do
    let options = R.mkBackgroundOptionsParam { R.backgroundOptionsParamCompletionWindow = R.Present window }
        stable = (R.textCreate "fixture-model" "hello")
          { R.createResponseBackground = R.Present (Just True), R.createResponseBackgroundOptions = R.Present options }
        beta = typedBetaCreate
          { R.betaCreateResponseBackground = R.Present (Just True), R.betaCreateResponseBackgroundOptions = R.Present options }
    it ("rejects stable SSE but accepts JSON for " ++ label) $
      checkBackgroundWindow [] window
        (\client emit -> fmap void (streamTypedResponse client stable (const emit)))
        (\client -> fmap void (executeResponseRequest client (R.Create stable)))
    it ("rejects beta SSE but accepts JSON for " ++ label) $
      checkBackgroundWindow [("beta", Just "true")] window
        (\client emit -> fmap void (streamBetaResponse client R.Beta beta (const emit)))
        (\client -> fmap void (executeResponseRequest client (R.BetaCreate R.Beta beta)))

checkBackgroundWindow :: Query -> R.BackgroundCompletionWindowEnum
                      -> (Client -> IO () -> IO (Either ClientError ()))
                      -> (Client -> IO (Either ClientError ())) -> Expectation
checkBackgroundWindow routing window start sendJSON = do
  requests <- newIORef []
  callbacks <- newIORef (0 :: Int)
  let app req respond = do
        body <- Wai.strictRequestBody req
        modifyIORef' requests ((Wai.requestMethod req, Wai.rawPathInfo req, Wai.queryString req, decode body) :)
        respond $ Wai.responseLBS status200 [(hContentType, "application/json")]
          (LBS.fromStrict (snapshot "resp_json" ",\"status\":\"queued\",\"incomplete_details\":null"))
      expected = object
        [ "model" .= String "fixture-model", "input" .= String "hello", "background" .= True
        , "background_options" .= object ["completion_window" .= window] ]
  result <- timeout 5000000 $ withLoopbackClient app $ \client -> do
    rejected <- start client (modifyIORef' callbacks (+ 1))
    readIORef requests `shouldReturn` []
    readIORef callbacks `shouldReturn` 0
    rejected `shouldBe` Left (InvalidResponse "Streaming requires the soonest background completion window")
    sendJSON client `shouldReturn` Right ()
  result `shouldBe` Just ()
  readIORef requests `shouldReturn` [(methodPost, "/v1/responses", routing, Just expected)]

typedSseContinuationSpec :: Spec
typedSseContinuationSpec = describe "typed SSE over loopback" $ do
  describe "stable" $
    typedResumeCases [] Nothing
      (\client -> streamTypedResponse client (R.textCreate "fixture-model" "hello"))
      (\options client -> streamTypedResponse client (stableCreate options))
      retrieveTypedResponseStream R.eventSequence stableId stableText stableFinished
  describe "beta" $
    typedResumeCases [("beta", Just "true")] (Just "responses_multi_agent=v1")
      (\client -> streamBetaResponse client R.MultiAgentV1 typedBetaCreate)
      (\options client -> streamBetaResponse client R.MultiAgentV1 (betaCreate options))
      (\client -> retrieveBetaResponseStream client R.MultiAgentV1)
      R.betaEventSequence betaId betaText betaFinished
  where
    stableCreate options = (R.textCreate "fixture-model" "hello")
      { R.createResponseBackground = R.Present (Just True), R.createResponseBackgroundOptions = options }
    betaCreate options = typedBetaCreate
      { R.betaCreateResponseBackground = R.Present (Just True), R.betaCreateResponseBackgroundOptions = options }
    stableId (R.StreamCreated event) = Just (R.responseId (R.responseCreatedEventResponse event))
    stableId _ = Nothing
    betaId (R.BetaStreamCreated event) = Just (R.betaResponseId (R.betaResponseCreatedEventResponse event))
    betaId _ = Nothing
    stableText (R.StreamOutputTextDelta event) = Just (R.responseTextDeltaEventDelta event)
    stableText _ = Nothing
    betaText (R.BetaStreamOutputTextDelta event) = Just (R.betaResponseTextDeltaEventDelta event)
    betaText _ = Nothing
    stableFinished (R.Finished response) = Just (R.responseId response, R.responseStatus response == R.Present R.ResponseStatusCompleted)
    stableFinished _ = Nothing
    betaFinished (R.Finished response) = Just (R.betaResponseId response, R.betaResponseStatus response == R.Present R.BetaResponseStatusCompleted)
    betaFinished _ = Nothing

data ResumeCase = ResumeCompleted | ResumeExpired | ResumeInterrupted | ResumeCallbackThrows | ResumeCancelled

typedResumeCases :: (Eq result, Show result, ToJSON event)
                 => Query -> Maybe ByteString
                 -> (Client -> (event -> IO ()) -> IO (Either ClientError result))
                 -> (R.Optional R.BackgroundOptionsParam -> Client -> (event -> IO ()) -> IO (Either ClientError result))
                 -> (Client -> Text -> R.RetrieveOptions -> (event -> IO ()) -> IO (Either ClientError result))
                 -> (event -> Maybe Integer) -> (event -> Maybe Text) -> (event -> Maybe Text)
                 -> (result -> Maybe (Text, Bool)) -> Spec
typedResumeCases routing betaHeader foreground start resume sequenceOf idOf textOf finished = do
  it "still sends and resumes a typed foreground stream" $
    checkTypedResume routing betaHeader 8 [] foreground resume sequenceOf idOf textOf finished ResumeCompleted
  it "resumes once after the last stored event with a default window" $ check R.Omitted [] ResumeCompleted
  it "resumes once with an explicit soonest window" $
    check (R.Present soonest) ["background_options" .= object ["completion_window" .= String "soonest"]] ResumeCompleted
  -- Characterize callback delivery, not a guarantee about server sequencing.
  forM_ [(9, "skipped"), (7, "repeated"), (6, "regressing")] $ \(number, kind) -> do
    it ("delivers a " ++ kind ++ " sequence before completion") $
      checkAt number R.Omitted [] ResumeCompleted
    it ("retains partial text after a " ++ kind ++ " sequence at EOF") $
      checkAt number R.Omitted [] ResumeInterrupted
  it "keeps the request ID and skips callbacks on an expired resume" $ check R.Omitted [] ResumeExpired
  it "reports EOF before a resumed terminal event" $ check R.Omitted [] ResumeInterrupted
  it "propagates the resume callback exception unchanged" $ check R.Omitted [] ResumeCallbackThrows
  it "closes the in-flight resume on local cancellation" $ check R.Omitted [] ResumeCancelled
  where
    soonest = R.mkBackgroundOptionsParam { R.backgroundOptionsParamCompletionWindow = R.Present R.BackgroundCompletionWindowEnumSoonest }
    check = checkAt 8
    checkAt number options windowFields =
      checkTypedResume routing betaHeader number (("background" .= True) : windowFields)
        (start options) resume sequenceOf idOf textOf finished

checkTypedResume :: (Eq result, Show result, ToJSON event)
                 => Query -> Maybe ByteString -> Integer -> [Pair]
                 -> (Client -> (event -> IO ()) -> IO (Either ClientError result))
                 -> (Client -> Text -> R.RetrieveOptions -> (event -> IO ()) -> IO (Either ClientError result))
                 -> (event -> Maybe Integer) -> (event -> Maybe Text) -> (event -> Maybe Text)
                 -> (result -> Maybe (Text, Bool)) -> ResumeCase -> Expectation
checkTypedResume routing betaHeader resumedNumber createFields start resume sequenceOf idOf textOf finished resumeCase = do
  requests <- newIORef []
  initialEvents <- newIORef []
  resumedEvents <- newIORef []
  savedCursor <- newIORef Nothing
  prefixSeen <- newEmptyMVar
  disconnected <- newEmptyMVar
  let origin = "/v1/responses"
      target = origin <> "/resp%2Fobserved"
      checkpointQuery = routing ++ [("stream", Just "true"), ("starting_after", Just "7")]
      createRequest = (methodPost, origin, routing)
      resumeRequest = (methodGet, target, checkpointQuery)
      expectedCreate = object
        (["model" .= String "fixture-model", "input" .= String "hello", "stream" .= True] ++ createFields)
      app req respond = do
        body <- Wai.strictRequestBody req
        let actual = (Wai.requestMethod req, Wai.rawPathInfo req, Wai.queryString req)
            headers = Wai.requestHeaders req
            validHeaders = lookup hAuthorization headers == Just "Bearer fixture-key"
              && lookup hAccept headers == Just "text/event-stream"
              && lookup "OpenAI-Beta" headers == betaHeader
        modifyIORef' requests (actual :)
        respond $ case () of
          _ | validHeaders && actual == createRequest && decode body == Just expectedCreate -> initialResponse
            | validHeaders && actual == resumeRequest && LBS.null body -> resumedResponse
            | otherwise -> unexpectedStreamRequest
      initialResponse = Wai.responseStream status200 [(hContentType, "text/event-stream")] $ \write flush -> do
        write (byteString (created <> frame (textEvent "7" "first") <> frame keepalive))
        flush
        await "initial text callback before EOF" prefixSeen
      buffered bytes = Wai.responseLBS status200 [(hContentType, "text/event-stream")] (LBS.fromStrict bytes)
      suffixEvent = textEvent (LBS.toStrict (encode resumedNumber)) "second"
      suffixFrame = frame suffixEvent
      stalled = Wai.responseRaw (\readPeer writePeer -> do
        writePeer (sseHeaders <> suffixFrame)
        readPeer >>= void . tryPutMVar disconnected . BS.null) unexpectedStreamRequest
      resumedResponse = case resumeCase of
        ResumeCompleted -> buffered (suffixFrame <> terminal)
        ResumeExpired -> Wai.responseLBS status404 [("x-request-id", "req_expired")] "{}"
        ResumeInterrupted -> buffered suffixFrame
        ResumeCallbackThrows -> stalled
        ResumeCancelled -> stalled
      observeInitial event = do
        modifyIORef' initialEvents (event :)
        forM_ (sequenceOf event) $ \cursor -> modifyIORef' savedCursor (const (Just cursor))
        forM_ (textOf event) $ \_ -> void (tryPutMVar prefixSeen ())
      created = frame ("{\"type\":\"response.created\",\"sequence_number\":1,\"response\":"
        <> snapshot "resp/observed" ",\"status\":\"in_progress\",\"incomplete_details\":null" <> "}")
      keepalive = "{\"type\":\"keepalive\",\"sequence_number\":100}"
      textEvent sequenceNumber fragment =
        ("{\"type\":\"response.output_text.delta\",\"sequence_number\":" <> sequenceNumber
         <> ",\"item_id\":\"item_text\",\"output_index\":0,\"content_index\":0,\"logprobs\":[],\"delta\":\""
         <> fragment <> "\"" <> maybe "" (const ",\"agent\":{\"agent_name\":\"fixture\"}") betaHeader <> "}")
      terminal = frame ("{\"type\":\"response.completed\",\"sequence_number\":"
        <> LBS.toStrict (encode (max 9 (resumedNumber + 1))) <> ",\"response\":"
        <> snapshot "resp/observed" ",\"status\":\"completed\",\"incomplete_details\":null" <> "}")
      textFrom events = [fragment | event <- events, Just fragment <- [textOf event]]
      json = decode . LBS.fromStrict
  result <- timeout 10000000 $ withLoopbackClient app $ \client -> do
    start client observeInitial `shouldReturn` Left (StreamFailure Interrupted)
    readIORef requests `shouldReturn` [createRequest]
    events <- reverse <$> readIORef initialEvents
    checkpoint <- readIORef savedCursor
    (rid, cursor) <- case ([observed | Just observed <- map idOf events], checkpoint) of
      ([observedId], Just observedCursor) -> pure (observedId, observedCursor)
      _ -> fail "the callback must retain the created ID and the last stored-event sequence"
    (rid, cursor) `shouldBe` ("resp/observed", 7)
    map sequenceOf events `shouldBe` [Just 1, Just 7, Nothing]
    map (Just . toJSON) (drop 1 events) `shouldBe` [json (textEvent "7" "first"), json keepalive]
    textFrom events `shouldBe` ["first"]
    let run afterEvent = resume client rid R.retrieveDefaults { R.startingAfter = R.Present cursor } $ \event -> do
          modifyIORef' resumedEvents (event :)
          afterEvent
    case resumeCase of
      ResumeCompleted -> do
        resumed <- run (pure ())
        (finished <$> resumed) `shouldBe` Right (Just (rid, True))
      ResumeExpired -> run (pure ()) `shouldReturn` Left (ApiError 404 (Just "req_expired") Nothing)
      ResumeInterrupted -> run (pure ()) `shouldReturn` Left (StreamFailure Interrupted)
      ResumeCallbackThrows -> do
        let marker = userError "resume-callback"
        shouldThrow (run (throwIO marker)) (== marker)
        await "peer close after resume callback exception" disconnected `shouldReturn` True
      ResumeCancelled -> do
        entered <- newEmptyMVar
        blocked <- newEmptyMVar
        cancelAfterEntry entered (run (void (tryPutMVar entered ()) >> takeMVar blocked))
        await "peer close after resume cancellation" disconnected `shouldReturn` True
    suffix <- readIORef resumedEvents
    case resumeCase of
      ResumeExpired -> null suffix `shouldBe` True
      _ -> do
        map sequenceOf suffix `shouldBe` [Just resumedNumber]
        map (Just . toJSON) suffix `shouldBe` [json suffixEvent]
        mconcat (textFrom (events ++ suffix)) `shouldBe` "firstsecond"
  result `shouldBe` Just ()
  (reverse <$> readIORef requests) `shouldReturn` [createRequest, resumeRequest]
