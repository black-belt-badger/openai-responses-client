{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Client
  ( Client, newClient, newClientWithManager, createResponse, createDetailed
  , executeResponseRequest
  , streamTypedResponse, retrieveTypedResponseStream
  , streamBetaResponse, retrieveBetaResponseStream
  , streamResponse, retrieveResponseStream, ClientError(..), decodeResponse ) where

import Control.Exception (Exception, SomeAsyncException, SomeException, catch, catchJust,
                          evaluate, fromException, mask, onException, throwIO, try)
import Control.Monad (mfilter)
import Data.Aeson
import OpenAI.Responses.Internal.Redaction
import qualified Data.Aeson.KeyMap as KM
import Data.Aeson.Types (parseMaybe)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.CaseInsensitive as CI
import Network.HTTP.Client
import qualified Network.HTTP.Client.Internal as HTTP
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Network.HTTP.Types (methodGet, methodPost, methodDelete, urlEncode)
import Network.HTTP.Types.Status (Status, statusCode, statusIsSuccessful)
import OpenAI.Responses (Optional(Present))
import qualified OpenAI.Responses as R
import qualified OpenAI.Responses.HTTP as Responses
import OpenAI.Responses.API
import OpenAI.Responses.Stream
import System.Timeout (timeout)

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
  base <- transportIO $ parseRequest "https://api.openai.com/v1/responses"
  pure base { requestHeaders = [("Authorization", "Bearer " <> key)]
            , checkResponse = \_ _ -> pure ()
            , redirectCount = 0 }

-- Only mark exceptions raised while the client is operating the transport.
-- Event callbacks run outside these handlers, even when they use http-client.
data TransportFailure = TransportFailure deriving Show
instance Exception TransportFailure

transportIO :: IO a -> IO a
transportIO action = catch action unavailable
  where
    unavailable :: HttpException -> IO a
    unavailable _ = throwIO TransportFailure

protect :: IO (Either ClientError a) -> IO (Either ClientError a)
protect action = catch action (\TransportFailure -> pure (Left TransportError))

createResponse :: Client -> TextRequest -> IO (Either ClientError TextResponse)
createResponse (Client manager key) payload = protect $ do
  req <- requestFor key payload
  withClientResponse (const True) manager req $ \res readChunk ->
    decodeResponse (responseStatus res) <$> readResponseBody (responseStatus res) readChunk

decodeResponse :: Status -> LBS.ByteString -> Either ClientError TextResponse
decodeResponse status body
  | statusIsSuccessful status = either (Left . InvalidResponse) Right (eitherDecode body)
  | otherwise = Left (HttpError (statusCode status))

createDetailed :: ToJSON a => Client -> a -> IO (Either ClientError OpenAI.Responses.API.Response)
createDetailed client@(Client _ key) payload = protect $ do
  req <- requestFor key payload
  readDetailedResponse client req

-- | Execute any stable or opt-in beta Responses operation in JSON mode.
-- Retrieve and create requests with streaming enabled need an SSE caller.
executeResponseRequest :: FromJSON result
                       => Client -> Responses.Request result event -> IO (Either ClientError result)
executeResponseRequest client@(Client _ key) operation
  | expectsStream = pure (Left (InvalidResponse "Expected a JSON Responses operation"))
  | otherwise = protect $ do
      request <- typedRequest key "application/json" parts
      readDetailedResponse client request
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
streamResponse client@(Client _ key) payload emit = case toJSON payload of
  Object fields -> protect $ do
    req <- requestFor key (Object (KM.insert "stream" (Bool True) fields))
    readResponseStream ((== Completed) . outcome) legacyReader client req emit
  _ -> pure (Left (InvalidResponse "Expected a request object"))

-- | Stream an existing response using its ID. To resume, supply the last
-- observed sequence in @startingAfter@ from @OpenAI.Responses.HTTP@. The server
-- selects events strictly after that cursor. Each call makes one retrieval request.
retrieveResponseStream :: Client -> Text -> Responses.RetrieveOptions -> (StreamEvent -> IO ())
                       -> IO (Either ClientError OpenAI.Responses.API.Response)
retrieveResponseStream client rid options =
  streamOperation ((== Completed) . outcome) legacyReader client (Responses.Retrieve rid (streamOptions options))

-- | Full stable events expose the created response ID and event cursor.
streamTypedResponse :: Client -> R.CreateResponse -> (R.ResponseStreamEvent -> IO ())
                    -> IO (Either ClientError (R.Terminal R.Response R.ResponseErrorEvent))
streamTypedResponse client payload
  | incompatibleStreamWindow (R.createResponseBackgroundOptions payload) = const (pure (Left streamWindowError))
  | otherwise = streamOperation terminalCompleted (typedReader redactStableSnapshot redactStable readTypedEventStream) client
      (R.Create payload { R.createResponseStream = Present (Just True) })

retrieveTypedResponseStream :: Client -> Text -> R.RetrieveOptions -> (R.ResponseStreamEvent -> IO ())
                            -> IO (Either ClientError (R.Terminal R.Response R.ResponseErrorEvent))
retrieveTypedResponseStream client rid options =
  streamOperation terminalCompleted (typedReader redactStableSnapshot redactStable readTypedEventStream) client (R.Retrieve rid (streamOptions options))

streamBetaResponse :: Client -> R.BetaOptions -> R.BetaCreateResponse -> (R.BetaResponseStreamEvent -> IO ())
                   -> IO (Either ClientError (R.Terminal R.BetaResponse R.BetaResponseErrorEvent))
streamBetaResponse client beta payload
  | incompatibleStreamWindow (R.betaCreateResponseBackgroundOptions payload) = const (pure (Left streamWindowError))
  | otherwise = streamOperation terminalCompleted (typedReader redactBetaSnapshot redactBeta readBetaEventStream) client
      (R.BetaCreate beta payload { R.betaCreateResponseStream = Present (Just True) })

incompatibleStreamWindow :: Optional R.BackgroundOptionsParam -> Bool
incompatibleStreamWindow (Present options) = case R.backgroundOptionsParamCompletionWindow options of
  Present R.BackgroundCompletionWindowEnum2h -> True
  Present R.BackgroundCompletionWindowEnum8h -> True
  _ -> False
incompatibleStreamWindow R.Omitted = False

streamWindowError :: ClientError
streamWindowError = InvalidResponse "Streaming requires the soonest background completion window"

retrieveBetaResponseStream :: Client -> R.BetaOptions -> Text -> R.RetrieveOptions
                           -> (R.BetaResponseStreamEvent -> IO ())
                           -> IO (Either ClientError (R.Terminal R.BetaResponse R.BetaResponseErrorEvent))
retrieveBetaResponseStream client beta rid options =
  streamOperation terminalCompleted (typedReader redactBetaSnapshot redactBeta readBetaEventStream) client (R.BetaRetrieve beta rid (streamOptions options))

streamOptions :: R.RetrieveOptions -> R.RetrieveOptions
streamOptions options = options { R.stream = Present True }

terminalCompleted :: R.Terminal response err -> Bool
terminalCompleted (R.Finished _) = True
terminalCompleted _ = False

streamOperation :: (result -> Bool) -> (ByteString -> BodyReader -> (event -> IO ()) -> IO (Either StreamError result))
                -> Client -> R.Request response wireEvent -> (event -> IO ()) -> IO (Either ClientError result)
streamOperation completed reader client@(Client _ key) operation emit = protect $ do
  req <- typedRequest key "text/event-stream" (R.requestParts operation)
  readResponseStream completed reader client req emit

readDetailedResponse :: FromJSON result => Client -> Request -> IO (Either ClientError result)
readDetailedResponse (Client manager key) req = withClientResponse (const True) manager req $ \res readChunk -> do
  body <- readResponseBody (responseStatus res) readChunk
  pure $ if statusIsSuccessful (responseStatus res)
    then either (Left . InvalidResponse) Right (eitherDecode body)
    else Left (serviceError key res body)

readResponseStream :: (result -> Bool) -> (ByteString -> BodyReader -> (event -> IO ()) -> IO (Either StreamError result))
                   -> Client -> Request -> (event -> IO ()) -> IO (Either ClientError result)
readResponseStream completed reader (Client manager key) req emit = withClientResponse completed manager req $ \res readChunk ->
  if statusIsSuccessful (responseStatus res)
    then either (Left . StreamFailure . redactStreamError key) Right <$> reader key readChunk emit
    else do
      body <- readResponseBody (responseStatus res) readChunk
      pure (Left (serviceError key res body))

-- A failed read cannot supply a complete error envelope. Keep the error
-- status and headers already received, even if the prefix looks like JSON.
readResponseBody :: Status -> BodyReader -> IO LBS.ByteString
readResponseBody status readChunk
  | statusIsSuccessful status = readBody
  | otherwise = catch readBody (\TransportFailure -> pure LBS.empty)
  where
    readBody = LBS.fromChunks <$> brConsume readChunk

withClientResponse :: (a -> Bool) -> Manager -> Request
                   -> (Network.HTTP.Client.Response BodyReader -> BodyReader -> IO (Either ClientError a))
                   -> IO (Either ClientError a)
withClientResponse completed manager req use = mask $ \restore -> do
  res <- transportIO (responseOpen req requestManager)
  let close = responseClose res
      readChunk = transportIO (readWithTimeout (brRead (responseBody res)))
      observe = do
        result <- use res readChunk
        success <- evaluate (either (const False) completed result)
        pure (result, success)
  (result, success) <- onException (restore observe) (try close :: IO (Either SomeException ()))
  if success then transportIO close
             else catchJust secondaryFailure close (const (pure ()))
  pure result
  where
    -- A synchronous close failure is secondary to an established failure.
    -- Cancellation types registered under SomeAsyncException still escape.
    secondaryFailure :: SomeException -> Maybe ()
    secondaryFailure err = case fromException err :: Maybe SomeAsyncException of
      Just _ -> Nothing
      Nothing -> Just ()
    -- http-client can replay a write after losing the response on a reused
    -- connection. Keep the existing pool and hooks, but disable that retry.
    requestManager
      | method req == methodGet = manager
      | otherwise = manager { HTTP.mRetryableException = const False }
    readWithTimeout readChunk = case HTTP.mResponseTimeout manager of
      HTTP.ResponseTimeoutNone -> readChunk
      HTTP.ResponseTimeoutMicro micros -> boundedRead micros readChunk
      HTTP.ResponseTimeoutDefault -> boundedRead 30000000 readChunk
    boundedRead micros readChunk = do
      chunk <- timeout micros readChunk
      maybe (throwIO (HttpExceptionRequest req ResponseTimeout)) pure chunk

serviceError :: ByteString -> Network.HTTP.Client.Response body -> LBS.ByteString -> ClientError
serviceError key res body = ApiError (statusCode (responseStatus res))
  (mfilter (safeBytes key) (lookup "x-request-id" (responseHeaders res)))
  (redactServiceError key <$> (decode body >>= parseMaybe (withObject "Error envelope" (.: "error"))))


redactServiceError :: ByteString -> ServiceError -> ServiceError
redactServiceError key err = err
  { errorCode = mfilter (safeText key) (errorCode err)
  , errorMessage = message key (errorMessage err)
  }

redactStreamError :: ByteString -> StreamError -> StreamError
redactStreamError key (ServiceEvent err) = ServiceEvent (redactServiceError key err)
redactStreamError key (InvalidEvent err) = InvalidEvent (T.unpack (message key (T.pack err)))
redactStreamError _ Interrupted = Interrupted

legacyReader :: ByteString -> BodyReader -> (StreamEvent -> IO ())
             -> IO (Either StreamError OpenAI.Responses.API.Response)
legacyReader key readChunk emit = fmap (fmap clean) (readEventStream readChunk emit)
  where
    clean response = case outcome response of
      Failed err -> response { outcome = Failed (fmap (redactServiceError key) err) }
      _ -> response

-- Sanitize only validated error terminals. Deliver provisional and successful
-- events exactly as decoded by the pinned API.
typedReader :: (ByteString -> response -> response) -> (ByteString -> err -> err)
            -> (BodyReader -> callback -> IO (Either StreamError (R.Terminal response err)))
            -> ByteString -> BodyReader -> callback -> IO (Either StreamError (R.Terminal response err))
typedReader snapshot redact reader key readChunk emit = fmap (fmap clean) (reader readChunk emit)
  where
    clean (R.StreamingError err) = R.StreamingError (redact key err)
    clean (R.Unsuccessful response) = R.Unsuccessful (snapshot key response)
    clean terminal = terminal

redactStable :: ByteString -> R.ResponseErrorEvent -> R.ResponseErrorEvent
redactStable key err = err
  { R.responseErrorEventCode = mfilter (safeText key) (R.responseErrorEventCode err)
  , R.responseErrorEventMessage = message key (R.responseErrorEventMessage err)
  , R.responseErrorEventParam = mfilter (safeText key) (R.responseErrorEventParam err)
  , R.responseErrorEventExtra = redactObject key (R.responseErrorEventExtra err)
  }

redactBeta :: ByteString -> R.BetaResponseErrorEvent -> R.BetaResponseErrorEvent
redactBeta key err = err
  { R.betaResponseErrorEventCode = mfilter (safeText key) (R.betaResponseErrorEventCode err)
  , R.betaResponseErrorEventMessage = message key (R.betaResponseErrorEventMessage err)
  , R.betaResponseErrorEventParam = mfilter (safeText key) (R.betaResponseErrorEventParam err)
  , R.betaResponseErrorEventExtra = redactObject key (R.betaResponseErrorEventExtra err)
  , R.betaResponseErrorEventAgent = mapOptional (fmap (redactAgent key)) (R.betaResponseErrorEventAgent err)
  }
