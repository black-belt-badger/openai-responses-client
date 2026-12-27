{-# LANGUAGE OverloadedStrings #-}
module TransportSpec (spec) where

import Data.Aeson (decode, object, (.=), Value(String))
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Network.HTTP.Client as HTTP
import Network.HTTP.Types
import qualified Network.Wai as Wai
import Network.Wai.Handler.Warp (testWithApplication)
import OpenAI.Responses.API
import OpenAI.Responses.Client
import Test.Hspec

spec :: Spec
spec = describe "POST /v1/responses over a loopback socket" $ do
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
  where
    isDecodeError (Left (InvalidResponse _)) = True
    isDecodeError _ = False

runFixture :: Status -> LBS.ByteString -> IO (Either ClientError TextResponse)
runFixture = runWith createResponse

runWith :: (Client -> TextRequest -> IO a) -> Status -> LBS.ByteString -> IO a
runWith send status body = testWithApplication (pure app) $ \port -> do
  destinations <- newIORef []
  let redirect req = do
        modifyIORef' destinations ((HTTP.host req, HTTP.secure req) :)
        pure req { HTTP.secure = False, HTTP.host = "127.0.0.1", HTTP.port = port }
      settings = HTTP.managerSetProxy HTTP.noProxy HTTP.defaultManagerSettings
  manager <- HTTP.newManager settings { HTTP.managerModifyRequest = redirect }
  result <- send (newClientWithManager manager "fixture-key") (TextRequest "fixture-model" "hello")
  seen <- reverse <$> readIORef destinations
  take 1 seen `shouldBe` [("api.openai.com", True)]
  pure result
  where
    app req respond = do
      payload <- Wai.strictRequestBody req
      let valid = and
            [ Wai.requestMethod req == methodPost
            , Wai.rawPathInfo req == "/v1/responses"
            , lookup hAuthorization (Wai.requestHeaders req) == Just "Bearer fixture-key"
            , lookup hContentType (Wai.requestHeaders req) == Just "application/json"
            , decode payload == Just (object ["model" .= String "fixture-model", "input" .= String "hello"])
            ]
      respond $ if valid then Wai.responseLBS status [(hContentType,"application/json"), ("x-request-id","req_fixture")] body
                         else Wai.responseLBS status400 [] "unexpected request"

successBody :: LBS.ByteString
successBody = "{\"id\":\"resp_local\",\"output\":[{\"type\":\"reasoning\"},{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"first\"},{\"type\":\"output_text\",\"text\":\"second\"}]}]}"
