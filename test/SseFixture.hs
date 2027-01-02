{-# LANGUAGE OverloadedStrings #-}
module SseFixture
  ( snapshot, frame, terminalFrameBytes
  , spawnItem, spawnOutputItem, childMessageItem, childToolItem
  , provenanceEvents, provenanceEvent, expectProvenance
  ) where

import Data.ByteString (ByteString)
import qualified OpenAI.Responses as R
import Test.Hspec (Expectation, expectationFailure, shouldBe)

snapshot :: ByteString -> ByteString -> ByteString
snapshot rid extra =
  "{\"object\":\"response\",\"id\":\"" <> rid <> "\",\"created_at\":1,"
  <> "\"access_programs\":null,\"metadata\":{},\"error\":null,\"instructions\":null,"
  <> "\"temperature\":1,\"top_p\":1,\"tools\":[],\"tool_choice\":\"auto\","
  <> "\"model\":\"fixture-model\",\"parallel_tool_calls\":false,\"output\":[]"
  <> extra <> "}"

frame :: ByteString -> ByteString
frame value = "data: " <> value <> "\n\n"

terminalFrameBytes :: ByteString -> ByteString -> ByteString
terminalFrameBytes kind rid = frame
  ("{\"type\":\"response." <> kind <> "\",\"sequence_number\":9,\"response\":"
  <> snapshot rid ",\"incomplete_details\":null" <> "}")

-- Synthetic items shared by the HTTP and streaming loopback peers.
spawnItem :: ByteString -> ByteString
spawnItem spawnCallId =
  "{\"type\":\"multi_agent_call\",\"id\":\"mac_spawn\",\"action\":\"spawn_agent\","
  <> "\"arguments\":\"{}\",\"call_id\":" <> spawnCallId <> "}"

spawnOutputItem :: ByteString
spawnOutputItem =
  "{\"type\":\"multi_agent_call_output\",\"id\":\"maco_spawn\",\"action\":\"spawn_agent\","
  <> "\"call_id\":\"call_spawn\",\"output\":[{\"type\":\"output_text\",\"text\":\"child_1\","
  <> "\"annotations\":[],\"logprobs\":[]}]}"

childMessageItem :: ByteString
childMessageItem =
  "{\"type\":\"agent_message\",\"id\":\"msg_child\",\"agent\":{\"agent_name\":\"child_1\"},"
  <> "\"author\":\"child_1\",\"recipient\":\"parent\",\"content\":[{\"type\":\"text\",\"text\":\"Ready\"}]}"

childToolItem :: ByteString
childToolItem =
  "{\"type\":\"function_call\",\"agent\":{\"agent_name\":\"child_1\"},\"call_id\":\"call_child\","
  <> "\"caller\":{\"type\":\"program\",\"caller_id\":\"call_program\"},\"name\":\"fixture_tool\",\"arguments\":\"{}\"}"

provenanceEvents :: ByteString -> [ByteString]
provenanceEvents envelope =
  [ provenanceEvent envelope "1" "0" (spawnItem "\"call_spawn\"")
  , provenanceEvent envelope "2" "1" spawnOutputItem
  , provenanceEvent (envelope <> ",\"agent\":{\"agent_name\":\"child_1\"}") "3" "2" childToolItem
  ]

provenanceEvent :: ByteString -> ByteString -> ByteString -> ByteString -> ByteString
provenanceEvent envelope sequenceNumber index item =
  "{\"type\":\"response.output_item.done\",\"sequence_number\":" <> sequenceNumber
  <> ",\"output_index\":" <> index <> ",\"item\":" <> item <> envelope <> "}"

expectProvenance :: [R.BetaResponseOutputItemDoneEvent] -> Expectation
expectProvenance events = do
  map R.betaResponseOutputItemDoneEventSequenceNumber events `shouldBe` [1, 2, 3]
  map R.betaResponseOutputItemDoneEventOutputIndex events `shouldBe` [0, 1, 2]
  case map R.betaResponseOutputItemDoneEventItem events of
    [ R.BetaOutputItemMultiAgentCall spawn
      , R.BetaOutputItemMultiAgentCallOutput output
      , R.BetaOutputItemFunctionCall tool ] -> do
        R.betaMultiAgentCallAction spawn `shouldBe` R.BetaMultiAgentActionSpawnAgent
        R.betaMultiAgentCallCallId spawn `shouldBe` "call_spawn"
        R.betaMultiAgentCallOutputAction output `shouldBe` R.BetaMultiAgentActionSpawnAgent
        R.betaMultiAgentCallOutputCallId output `shouldBe` R.betaMultiAgentCallCallId spawn
        map R.outputTextContentText (R.betaMultiAgentCallOutputOutput output) `shouldBe` ["child_1"]
        R.betaFunctionToolCallCallId tool `shouldBe` "call_child"
        R.betaFunctionToolCallName tool `shouldBe` "fixture_tool"
        case R.betaFunctionToolCallAgent tool of
          R.Present (Just agent) -> R.betaAgentTagAgentName agent `shouldBe` "child_1"
          other -> expectationFailure ("Unexpected child tool agent: " ++ show other)
        case R.betaFunctionToolCallCaller tool of
          R.Present (Just (R.ToolCallCallerProgram caller)) ->
            R.programToolCallCallerCallerId caller `shouldBe` "call_program"
          other -> expectationFailure ("Unexpected child tool caller: " ++ show other)
    other -> expectationFailure ("Unexpected beta provenance items: " ++ show other)
  case map R.betaResponseOutputItemDoneEventAgent events of
    [R.Omitted, R.Omitted, R.Present (Just agent)] ->
      R.betaAgentTagAgentName agent `shouldBe` "child_1"
    other -> expectationFailure ("Unexpected event agent tags: " ++ show other)
