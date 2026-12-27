{-# LANGUAGE OverloadedStrings #-}
module ClientSpec (spec) where

import Network.HTTP.Types.Status (mkStatus, status200)
import OpenAI.Responses.Client
import Test.Hspec
import Test.QuickCheck

spec :: Spec
spec = do
  it "preserves unsuccessful HTTP status codes" $ property $
    forAll (chooseInt (400,599)) $ \code ->
      decodeResponse (mkStatus code "") "{}" == Left (HttpError code)
  it "reports malformed success responses" $
    decodeResponse status200 "{}" `shouldSatisfy` isInvalid
  where
    isInvalid (Left (InvalidResponse _)) = True
    isInvalid _ = False
