{-# LANGUAGE OverloadedStrings #-}
module TransportSpec (spec) where

import Control.Concurrent.MVar (newEmptyMVar, takeMVar, tryPutMVar)
import Control.Monad (void)
import Data.Aeson (FromJSON, decode, object, toJSON, (.=), Value(String))
import Data.ByteString (ByteString)
import Data.Aeson.Types (Pair)
import Data.ByteString.Builder (Builder)
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Network.HTTP.Client as HTTP
import Network.HTTP.Types
import qualified Network.Wai as Wai
import Network.Wai.Handler.Warp (testWithApplication)
import qualified OpenAI.Responses as R
import OpenAI.Responses.API
import OpenAI.Responses.Client
import OpenAI.Responses.Stream (StreamError(Interrupted), StreamEvent(TextDelta))
import System.Timeout (timeout)
import Test.Hspec

spec :: Spec
spec = do
  legacySpec
  httpMatrixSpec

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
completedFrame = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_local\",\"status\":\"completed\",\"output\":[]}}\n\n"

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
withLoopbackClient app send = testWithApplication (pure app) $ \port -> do
  destinations <- newIORef []
  let redirect req = do
        modifyIORef' destinations ((HTTP.host req, HTTP.secure req) :)
        pure req { HTTP.secure = False, HTTP.host = "127.0.0.1", HTTP.port = port }
      settings = HTTP.managerSetProxy HTTP.noProxy HTTP.defaultManagerSettings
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
  withLoopbackClient app (\client -> executeResponseRequest client request)
  where
    app req respond = do
      payload <- Wai.strictRequestBody req
      let headers = Wai.requestHeaders req
          contentType = if LBS.null sent then Nothing else Just "application/json"
          validBody = if LBS.null sent then LBS.null payload else (decode payload :: Maybe Value) == decode sent
          valid = and
            [ Wai.requestMethod req == verb, Wai.rawPathInfo req == route, Wai.queryString req == query
            , lookup hAuthorization headers == Just "Bearer fixture-key"
            , lookup hAccept headers == Just "application/json"
            , lookup hContentType headers == contentType
            , lookup "OpenAI-Beta" headers == betaHeader, validBody ]
      respond $ if valid
        then Wai.responseLBS status [(hContentType, "application/json"), ("x-request-id", "req_matrix")] reply
        else Wai.responseLBS status400 [] "unexpected operation request"

responseFixture :: LBS.ByteString -> LBS.ByteString
responseFixture status =
  "{\"object\":\"response\",\"id\":\"resp/a? b\",\"status\":\"" <> status <> "\","
  <> "\"access_programs\":null,\"created_at\":1,\"error\":null,\"incomplete_details\":null,"
  <> "\"instructions\":null,\"output\":[],\"parallel_tool_calls\":true,\"model\":\"m\","
  <> "\"tools\":[],\"metadata\":{},\"tool_choice\":\"auto\",\"temperature\":1,\"top_p\":1}"

finalPage :: LBS.ByteString
finalPage = "{\"object\":\"list\",\"data\":[],\"has_more\":false,\"first_id\":\"\",\"last_id\":\"\"}"

compactFixture :: LBS.ByteString
compactFixture =
  "{\"object\":\"response.compaction\",\"id\":\"cmp_local\",\"safety_identifier\":null,\"output\":[],\"created_at\":1,"
  <> "\"usage\":{\"input_tokens\":3,\"input_tokens_details\":{\"cached_tokens\":0,\"cache_write_tokens\":0},"
  <> "\"output_tokens\":1,\"output_tokens_details\":{\"reasoning_tokens\":0},\"total_tokens\":4}}"
