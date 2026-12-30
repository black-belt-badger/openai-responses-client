{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Responses.Internal.Redaction
  ( safeBytes, safeText, message, redactObject, mapOptional, redactAgent
  , redactStableSnapshot, redactBetaSnapshot, redactSocketError, redactBetaSocketError
  , redactFailedEvent, redactBetaFailedEvent, redactInjectFailed ) where

import Data.Aeson (Object, Value(..))
import qualified Data.Aeson.Key as Key
import qualified Data.Aeson.KeyMap as KM
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.Text (Text)
import qualified Data.Text.Encoding as TE
import qualified OpenAI.Responses as R

safeBytes :: ByteString -> ByteString -> Bool
safeBytes key value = BS.null key || not (key `BS.isInfixOf` value)

safeText :: ByteString -> Text -> Bool
safeText key = safeBytes key . TE.encodeUtf8

message :: ByteString -> Text -> Text
message key value = if safeText key value then value else ""

-- Unknown diagnostic fields can contain nested JSON and peer-chosen names.
redactObject :: ByteString -> Object -> Object
redactObject key fields = KM.fromList
  [(name, clean value) | (name, value) <- KM.toList fields, safeText key (Key.toText name)]
  where
    clean (String value) = String (message key value)
    clean (Object value) = Object (redactObject key value)
    clean (Array values) = Array (fmap clean values)
    clean value = value

mapOptional :: (a -> b) -> R.Optional a -> R.Optional b
mapOptional f (R.Present value) = R.Present (f value)
mapOptional _ R.Omitted = R.Omitted

redactAgent :: ByteString -> R.BetaAgentTag -> R.BetaAgentTag
redactAgent key agent = agent
  { R.betaAgentTagAgentName = message key (R.betaAgentTagAgentName agent)
  , R.betaAgentTagExtra = redactObject key (R.betaAgentTagExtra agent)
  }

redactStableSnapshot :: ByteString -> R.Response -> R.Response
redactStableSnapshot key response = response
  { R.responseError = fmap (redactSnapshotError key) (R.responseError response) }

redactBetaSnapshot :: ByteString -> R.BetaResponse -> R.BetaResponse
redactBetaSnapshot key response = response
  { R.betaResponseError = fmap (redactSnapshotError key) (R.betaResponseError response) }

redactSnapshotError :: ByteString -> R.ResponseErrorValue -> R.ResponseErrorValue
redactSnapshotError key err = err
  { R.responseErrorValueMessage = message key (R.responseErrorValueMessage err)
  , R.responseErrorValueCode = case R.responseErrorValueCode err of
      R.ResponseErrorCodeUnknown value -> R.ResponseErrorCodeUnknown (message key value)
      known -> known
  , R.responseErrorValueParam = mapOptional (fmap (message key)) (R.responseErrorValueParam err)
  , R.responseErrorValueType = mapOptional (fmap (message key)) (R.responseErrorValueType err)
  , R.responseErrorValueMisalignment = mapOptional (redactMisalignment key) (R.responseErrorValueMisalignment err)
  , R.responseErrorValueExtra = redactObject key (R.responseErrorValueExtra err)
  }

redactMisalignment :: ByteString -> R.MisalignmentErrorDetailsResource -> R.MisalignmentErrorDetailsResource
redactMisalignment key details = details
  { R.misalignmentErrorDetailsResourceReviewTarget = mapOptional (fmap clean) (R.misalignmentErrorDetailsResourceReviewTarget details)
  , R.misalignmentErrorDetailsResourceErrorType = mapOptional clean (R.misalignmentErrorDetailsResourceErrorType details)
  , R.misalignmentErrorDetailsResourceDetailedExplanation = mapOptional clean (R.misalignmentErrorDetailsResourceDetailedExplanation details)
  , R.misalignmentErrorDetailsResourceSteer = mapOptional steer (R.misalignmentErrorDetailsResourceSteer details)
  , R.misalignmentErrorDetailsResourceExtra = redactObject key (R.misalignmentErrorDetailsResourceExtra details)
  }
  where
    clean = message key
    steer value = value
      { R.misalignmentSteerMessage = clean (R.misalignmentSteerMessage value)
      , R.misalignmentSteerExtra = redactObject key (R.misalignmentSteerExtra value)
      }

redactHeaders :: ByteString -> KM.KeyMap Text -> KM.KeyMap Text
redactHeaders key fields = KM.fromList
  [(name, message key value) | (name, value) <- KM.toList fields, safeText key (Key.toText name)]

redactSocketError :: ByteString -> R.ResponseWsError -> R.ResponseWsError
redactSocketError key event = event
  { R.responseWsErrorStreamId = mapOptional clean (R.responseWsErrorStreamId event)
  , R.responseWsErrorExtra = redactObject key (R.responseWsErrorExtra event)
  , R.responseWsErrorError = payload (R.responseWsErrorError event)
  }
  where
    clean = message key
    payload err = err
      { R.responseWsErrorErrorType = clean (R.responseWsErrorErrorType err)
      , R.responseWsErrorErrorCode = fmap clean (R.responseWsErrorErrorCode err)
      , R.responseWsErrorErrorMessage = clean (R.responseWsErrorErrorMessage err)
      , R.responseWsErrorErrorParam = mapOptional (fmap clean) (R.responseWsErrorErrorParam err)
      , R.responseWsErrorErrorHeaders = mapOptional (redactHeaders key) (R.responseWsErrorErrorHeaders err)
      , R.responseWsErrorErrorMisalignment = mapOptional (redactMisalignment key) (R.responseWsErrorErrorMisalignment err)
      , R.responseWsErrorErrorDetails = mapOptional detail (R.responseWsErrorErrorDetails err)
      , R.responseWsErrorErrorExtra = redactObject key (R.responseWsErrorErrorExtra err)
      }
    detail value = value
      { R.responseWsErrorErrorDetailsBufferId = mapOptional clean (R.responseWsErrorErrorDetailsBufferId value)
      , R.responseWsErrorErrorDetailsExtra = redactObject key (R.responseWsErrorErrorDetailsExtra value)
      }

redactBetaSocketError :: ByteString -> R.BetaResponseWsError -> R.BetaResponseWsError
redactBetaSocketError key event = event
  { R.betaResponseWsErrorStreamId = mapOptional clean (R.betaResponseWsErrorStreamId event)
  , R.betaResponseWsErrorExtra = redactObject key (R.betaResponseWsErrorExtra event)
  , R.betaResponseWsErrorError = payload (R.betaResponseWsErrorError event)
  , R.betaResponseWsErrorAgent = mapOptional (fmap (redactAgent key)) (R.betaResponseWsErrorAgent event)
  }
  where
    clean = message key
    payload err = err
      { R.betaResponseWsErrorErrorType = clean (R.betaResponseWsErrorErrorType err)
      , R.betaResponseWsErrorErrorCode = fmap clean (R.betaResponseWsErrorErrorCode err)
      , R.betaResponseWsErrorErrorMessage = clean (R.betaResponseWsErrorErrorMessage err)
      , R.betaResponseWsErrorErrorParam = mapOptional (fmap clean) (R.betaResponseWsErrorErrorParam err)
      , R.betaResponseWsErrorErrorHeaders = mapOptional (redactHeaders key) (R.betaResponseWsErrorErrorHeaders err)
      , R.betaResponseWsErrorErrorMisalignment = mapOptional (redactMisalignment key) (R.betaResponseWsErrorErrorMisalignment err)
      , R.betaResponseWsErrorErrorDetails = mapOptional detail (R.betaResponseWsErrorErrorDetails err)
      , R.betaResponseWsErrorErrorExtra = redactObject key (R.betaResponseWsErrorErrorExtra err)
      }
    detail value = value
      { R.betaResponseWsErrorErrorDetailsBufferId = mapOptional clean (R.betaResponseWsErrorErrorDetailsBufferId value)
      , R.betaResponseWsErrorErrorDetailsExtra = redactObject key (R.betaResponseWsErrorErrorDetailsExtra value)
      }

redactFailedEvent :: ByteString -> R.ResponseFailedEvent -> R.ResponseFailedEvent
redactFailedEvent key event = event
  { R.responseFailedEventResponse = redactStableSnapshot key (R.responseFailedEventResponse event)
  , R.responseFailedEventExtra = redactObject key (R.responseFailedEventExtra event)
  }

redactBetaFailedEvent :: ByteString -> R.BetaResponseFailedEvent -> R.BetaResponseFailedEvent
redactBetaFailedEvent key event = event
  { R.betaResponseFailedEventResponse = redactBetaSnapshot key (R.betaResponseFailedEventResponse event)
  , R.betaResponseFailedEventExtra = redactObject key (R.betaResponseFailedEventExtra event)
  , R.betaResponseFailedEventAgent = mapOptional (fmap (redactAgent key)) (R.betaResponseFailedEventAgent event)
  }

redactInjectFailed :: ByteString -> R.BetaResponseInjectFailedEvent -> R.BetaResponseInjectFailedEvent
redactInjectFailed key event = event
  { R.betaResponseInjectFailedEventError = err
      { R.betaResponseInjectFailedEventErrorMessage = message key (R.betaResponseInjectFailedEventErrorMessage err)
      , R.betaResponseInjectFailedEventErrorExtra = redactObject key (R.betaResponseInjectFailedEventErrorExtra err)
      }
  , R.betaResponseInjectFailedEventExtra = redactObject key (R.betaResponseInjectFailedEventExtra event)
  , R.betaResponseInjectFailedEventStreamId = mapOptional (message key) (R.betaResponseInjectFailedEventStreamId event)
  }
  where
    err = R.betaResponseInjectFailedEventError event
