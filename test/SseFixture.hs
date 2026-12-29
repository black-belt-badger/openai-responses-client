{-# LANGUAGE OverloadedStrings #-}
module SseFixture (snapshot, frame, terminalFrameBytes) where

import Data.ByteString (ByteString)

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
