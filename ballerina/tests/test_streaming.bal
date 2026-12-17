// Copyright (c) 2025 WSO2 LLC (http://www.wso2.com).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/ai;
import ballerina/ai.observe;
import ballerina/http;
import ballerina/test;

const STREAM_SERVICE_URL = "http://localhost:8081/sse";
// Nothing listens on this port, so requests to it fail to connect.
const UNREACHABLE_SERVICE_URL = "http://localhost:8199";

isolated function streamProvider(string scenario) returns ModelProvider|ai:Error =>
    new (API_KEY, DEEPSEEK_CHAT, string `${STREAM_SERVICE_URL}/${scenario}`);

// Drains a chunk stream into a list, so a test can assert over the whole sequence.
isolated function collectChunks(stream<ai:ChatMessageChunk, ai:Error?> chunks)
        returns ai:ChatMessageChunk[]|ai:Error {
    ai:ChatMessageChunk[] collected = [];
    while true {
        record {|ai:ChatMessageChunk value;|}|ai:Error? next = chunks.next();
        if next is () {
            return collected;
        }
        if next is ai:Error {
            return next;
        }
        collected.push(next.value);
    }
}

// Concatenates every text fragment in a chunk sequence.
isolated function joinContent(ai:ChatMessageChunk[] chunks) returns string {
    string text = "";
    foreach ai:ChatMessageChunk chunk in chunks {
        text += chunk.content ?: "";
    }
    return text;
}

// Concatenates every reasoning fragment in a chunk sequence.
isolated function joinReasoning(ai:ChatMessageChunk[] chunks) returns string {
    string reasoning = "";
    foreach ai:ChatMessageChunk chunk in chunks {
        reasoning += chunk.reasoning ?: "";
    }
    return reasoning;
}

// The finish reason of the one chunk that carries it, or `()` when none does.
isolated function finishReasonOf(ai:ChatMessageChunk[] chunks) returns ai:FinishReason? {
    foreach ai:ChatMessageChunk chunk in chunks {
        ai:FinishReason? finishReason = chunk.finishReason;
        if finishReason is ai:FinishReason {
            return finishReason;
        }
    }
    return ();
}

@test:Config
function testChatAsStreamCollectsTextFragments() returns error? {
    ModelProvider model = check streamProvider("text");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    ai:ChatMessageChunk[] chunks = check collectChunks(chunkStream);

    test:assertEquals(joinContent(chunks), "Hello world");
    test:assertEquals(finishReasonOf(chunks), ai:STOP);
    test:assertEquals(chunks[0].id, "chat-1");
    // `role` must be set on every chunk, not only the first.
    foreach ai:ChatMessageChunk chunk in chunks {
        test:assertEquals(chunk.role, ai:ASSISTANT);
    }
}

@test:Config
function testChatAsStreamBindsChunksWithoutEnvelopeFields() returns error? {
    // A chunk type that required `id`, `object`, `created`, `model` or `system_fingerprint`
    // would fail to bind here, and the skip-on-failure path would hand the caller an empty
    // stream that looks successful.
    ModelProvider model = check streamProvider("minimal");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    ai:ChatMessageChunk[] chunks = check collectChunks(chunkStream);

    test:assertEquals(joinContent(chunks), "Lean envelope");
    test:assertEquals(finishReasonOf(chunks), ai:STOP);
}

// A choice with no `delta` or no `index` and a usage chunk with only a total are well-formed, and none of them may
// end the stream: the content is fine even when a non-essential field is not there.
@test:Config
function testChatAsStreamToleratesLeanFrames() returns error? {
    ModelProvider model = check streamProvider("lean");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    ai:ChatMessageChunk[] chunks = check collectChunks(chunkStream);

    test:assertEquals(joinContent(chunks), "Hello world");
    test:assertEquals(finishReasonOf(chunks), ai:STOP);
}

@test:Config
function testChatAsStreamForwardsToolCallFragments() returns error? {
    ModelProvider model = check streamProvider("tools");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Weather and time?"});
    ai:ChatMessageChunk[] chunks = check collectChunks(chunkStream);

    // Fragments must be forwarded on every chunk, not just the first, and stay correlated
    // by `index` so the caller can accumulate the arguments of each call.
    map<string> argumentsByIndex = {};
    map<string> namesByIndex = {};
    map<string> idsByIndex = {};
    foreach ai:ChatMessageChunk chunk in chunks {
        test:assertEquals(chunk.role, ai:ASSISTANT);
        ai:ToolCallChunk[]? toolCalls = chunk.toolCalls;
        if toolCalls is () {
            continue;
        }
        foreach ai:ToolCallChunk toolCall in toolCalls {
            string key = toolCall.index.toString();
            string? id = toolCall?.id;
            if id is string {
                idsByIndex[key] = id;
            }
            string? name = toolCall?.name;
            if name is string {
                namesByIndex[key] = name;
            }
            string? arguments = toolCall?.arguments;
            if arguments is string {
                argumentsByIndex[key] = (argumentsByIndex[key] ?: "") + arguments;
            }
        }
    }

    test:assertEquals(idsByIndex, {"0": "call_a", "1": "call_b"});
    test:assertEquals(namesByIndex, {"0": "getWeather", "1": "getTime"});
    test:assertEquals(argumentsByIndex, {"0": string `{"city":"Colombo"}`, "1": "{}"});
    test:assertEquals(finishReasonOf(chunks), ai:TOOL_CALLS);
}

@test:Config
function testChatAsStreamMapsReasoningContent() returns error? {
    ModelProvider model = check streamProvider("reasoning");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "What is 6 times 7?"});
    ai:ChatMessageChunk[] chunks = check collectChunks(chunkStream);

    test:assertEquals(joinReasoning(chunks), "Let me think about it");
    test:assertEquals(joinContent(chunks), "42");
}

// DeepSeek's `insufficient_system_resource` means it ran out of capacity and stopped part-way. `ai:FinishReason`
// has no value for it, and mapping it to "no finish reason" would hand the caller an answer that looks complete,
// so it ends the stream with an error. The text streamed before it is still delivered.
@test:Config
function testChatAsStreamReportsInsufficientSystemResourceAsAnError() returns error? {
    ModelProvider model = check streamProvider("unknownfinish");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    [string, ai:Error?] [text, failure] = drainTextAndError(chunkStream);

    test:assertEquals(text, "Partial");
    test:assertTrue(failure is ai:LlmConnectionError, "Running out of capacity must not look like a normal finish");
    test:assertTrue((<ai:Error>failure).message().includes("insufficient_system_resource"),
            string `Unexpected message: ${(<ai:Error>failure).message()}`);
}

@test:Config
function testGenerateAsStreamReportsInsufficientSystemResourceAsAnError() returns error? {
    ModelProvider model = check streamProvider("unknownfinish");
    stream<string, ai:Error?> textStream = check model->generateAsStream(`Say hello`);
    string[] fragments = [];
    ai:Error? failure = ();
    while true {
        record {|string value;|}|ai:Error? next = textStream.next();
        if next is () {
            break;
        }
        if next is ai:Error {
            failure = next;
            break;
        }
        fragments.push(next.value);
    }
    test:assertEquals(fragments, ["Partial"]);
    test:assertTrue(failure is ai:LlmConnectionError, "A partial answer must be reported as incomplete");
}

@test:Config
function testFinishReasonMapping() {
    test:assertEquals(mapFinishReason("stop"), ai:STOP);
    test:assertEquals(mapFinishReason("length"), ai:LENGTH);
    test:assertEquals(mapFinishReason("tool_calls"), ai:TOOL_CALLS);
    test:assertEquals(mapFinishReason("function_call"), ai:TOOL_CALLS);
    test:assertEquals(mapFinishReason("content_filter"), ai:CONTENT_FILTER);
    test:assertEquals(mapFinishReason("insufficient_system_resource"), ());
    test:assertEquals(mapFinishReason(()), ());
}

@test:Config
function testToAiChunkSkipsEventsWithNothingForTheCaller() {
    // No choices at all.
    test:assertEquals(toAiChunk({choices: []}), ());
    // A role-only opening delta with empty content.
    test:assertEquals(toAiChunk({choices: [{index: 0, delta: {content: ""}}]}), ());
    // A usage-only trailing chunk carries no choices.
    test:assertEquals(toAiChunk({choices: [], usage: {prompt_tokens: 1, completion_tokens: 1}}), ());

    ai:ChatMessageChunk expectedContent = {role: ai:ASSISTANT, content: "Hi"};
    test:assertEquals(toAiChunk({choices: [{index: 0, delta: {content: "Hi"}}]}), expectedContent);

    ai:ChatMessageChunk expectedFinish = {id: "c1", role: ai:ASSISTANT, finishReason: ai:STOP};
    test:assertEquals(toAiChunk({id: "c1", choices: [{index: 0, delta: {}, finish_reason: "stop"}]}), expectedFinish);
}

@test:Config
function testChatAsStreamSurfacesMidStreamError() returns error? {
    // Skipping the error frame would end the stream silently, handing the caller a truncated
    // answer that looks complete.
    ModelProvider model = check streamProvider("midstreamerror");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    ai:ChatMessageChunk[]|ai:Error result = collectChunks(chunkStream);

    if result is ai:ChatMessageChunk[] {
        test:assertFail("Expected the mid-stream error frame to fail the stream");
    }
    test:assertTrue(result.message().includes("Rate limit reached"),
            string `Expected the model's own message: ${result.message()}`);
}

@test:Config
function testChatAsStreamSurfacesMalformedFrame() returns error? {
    ModelProvider model = check streamProvider("malformed");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    ai:ChatMessageChunk[]|ai:Error result = collectChunks(chunkStream);

    if result is ai:ChatMessageChunk[] {
        test:assertFail("Expected an unparseable frame to fail the stream");
    }
    test:assertTrue(result is ai:LlmInvalidResponseError,
            string `Expected an invalid-response error: ${result.message()}`);
}

// Drains a chunk stream, keeping the text that arrived and the error that ended it, if any.
isolated function drainTextAndError(stream<ai:ChatMessageChunk, ai:Error?> chunks) returns [string, ai:Error?] {
    string text = "";
    while true {
        record {|ai:ChatMessageChunk value;|}|ai:Error? next = chunks.next();
        if next is () {
            return [text, ()];
        }
        if next is ai:Error {
            return [text, next];
        }
        text += next.value.content ?: "";
    }
}

// An event stream that serves the given events and records whether it was closed, which is what returns the
// underlying connection to the pool.
isolated class RecordingEventStream {
    private final readonly & http:SseEvent[] events;
    private int position = 0;
    private boolean closed = false;

    isolated function init(http:SseEvent[] events) {
        self.events = events.cloneReadOnly();
    }

    public isolated function next() returns record {|http:SseEvent value;|}|error? {
        lock {
            if self.position < self.events.length() {
                int index = self.position;
                self.position += 1;
                return {value: self.events[index].clone()};
            }
        }
        return ();
    }

    public isolated function close() returns error? {
        lock {
            self.closed = true;
        }
    }

    isolated function wasClosed() returns boolean {
        lock {
            return self.closed;
        }
    }
}

// The response ends at `[DONE]` (or at an error), but its connection is only returned to the pool once the body is
// closed, and a caller that reads to the end never calls `close()`: the stream must release it by itself.
@test:Config
function testConnectionIsReleasedWhenTheStreamEnds() returns error? {
    foreach http:SseEvent[] events in [
        [{data: chatChunk(string `{"role":"assistant","content":"Hi"}`)}, {data: chatChunkWithFinishReason("stop")},
            {data: "[DONE]"}],
        [{data: chatChunk(string `{"role":"assistant","content":"Hi"}`)}, {data: "{not json"}],
        [{data: chatChunk(string `{"role":"assistant","content":"Hi"}`)}]
    ] {
        RecordingEventStream recording = new (events);
        stream<http:SseEvent, error?> sse = new (recording);
        final observe:ChatSpan span = observe:createChatSpan("deepseek-chat");
        DeepSeekChunkIterator iterator = new (sse, span, isolated function(ai:Error? err) {
            span.close(err);
        });
        while true {
            record {|ai:ChatMessageChunk value;|}|ai:Error? next = iterator.next();
            if next is () || next is ai:Error {
                break;
            }
        }
        test:assertTrue(recording.wasClosed(), "The connection must be released once the stream has ended");
        // Closing afterwards is still fine.
        test:assertEquals(iterator.close(), ());
    }
}

// A stream that ends with neither a finish reason nor `[DONE]` was cut short, so it must not be handed to the
// caller as a normal completion; the text that did arrive is still delivered first.
@test:Config
function testChatAsStreamTruncatedStreamIsAnError() returns error? {
    ModelProvider model = check streamProvider("truncated");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    [string, ai:Error?] [text, failure] = drainTextAndError(chunkStream);

    test:assertEquals(text, "Partial", "The text received before the cut-off must still be delivered");
    test:assertTrue(failure is ai:LlmInvalidResponseError, "A truncated stream must fail, not look complete");
    test:assertTrue((<ai:Error>failure).message().includes("ended before the response was complete"),
            string `Unexpected message: ${(<ai:Error>failure).message()}`);
}

@test:Config
function testGenerateAsStreamTruncatedStreamIsAnError() returns error? {
    ModelProvider model = check streamProvider("truncated");
    stream<string, ai:Error?> textStream = check model->generateAsStream(`Say hello`);
    string[] fragments = [];
    ai:Error? failure = ();
    while true {
        record {|string value;|}|ai:Error? next = textStream.next();
        if next is () {
            break;
        }
        if next is ai:Error {
            failure = next;
            break;
        }
        fragments.push(next.value);
    }
    test:assertEquals(fragments, ["Partial"]);
    test:assertTrue(failure is ai:Error, "The truncation must be reported after the partial text");
}

// A finish reason without the `[DONE]` sentinel is a complete response, not a truncated one.
@test:Config
function testChatAsStreamCompletesWithFinishReasonAndNoDoneSentinel() returns error? {
    ModelProvider model = check streamProvider("nodone");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    ai:ChatMessageChunk[] chunks = check collectChunks(chunkStream);

    test:assertEquals(joinContent(chunks), "Hello");
    test:assertEquals(finishReasonOf(chunks), ai:STOP);
}

// A plain-text frame must be reported with the text the server sent, not with the JSON parser's internal error
// name, and with the reason in the message: a query expression over the stream surfaces an error's cause.
@test:Config
function testChatAsStreamPlainTextFrameReportsThePayload() returns error? {
    ModelProvider model = check streamProvider("plaintext");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    [string, ai:Error?] [_, failure] = drainTextAndError(chunkStream);

    test:assertTrue(failure is ai:LlmInvalidResponseError, "A non-JSON frame is an invalid response");
    string message = (<ai:Error>failure).message();
    test:assertTrue(message.includes(PLAIN_TEXT_FRAME), string `The server's text must be in the message: ${message}`);
    test:assertFalse(message.includes("FromJsonStringError"), string `The parser's error name leaked: ${message}`);
    test:assertTrue((<ai:Error>failure).cause() is (), "The reason belongs in the message, not in a cause");
}

@test:Config
function testChatAsStreamMalformedFrameMessageShowsThePayload() returns error? {
    ModelProvider model = check streamProvider("malformed");
    stream<ai:ChatMessageChunk, ai:Error?> chunkStream =
        check model->chatAsStream({role: ai:USER, content: "Say hello"});
    [string, ai:Error?] [_, failure] = drainTextAndError(chunkStream);

    string message = (<ai:Error>failure).message();
    test:assertTrue(message.includes("{not json at all"), string `The payload must be in the message: ${message}`);
    test:assertFalse(message.includes("FromJsonStringError"), string `The parser's error name leaked: ${message}`);
}

@test:Config
function testChatAsStreamSurfacesHttpErrorStatus() returns error? {
    ModelProvider model = check streamProvider("unauthorized");
    stream<ai:ChatMessageChunk, ai:Error?>|ai:Error result =
        model->chatAsStream({role: ai:USER, content: "Say hello"});

    if result !is ai:Error {
        test:assertFail("Expected a 401 to fail before the stream opens");
    }
    // The caller needs DeepSeek's own message, not just "the stream could not be opened".
    test:assertTrue(result.message().includes("401"), string `Expected the status: ${result.message()}`);
    test:assertTrue(result.message().includes("Authentication Fails"),
            string `Expected the API error message: ${result.message()}`);
}

// A non-JSON error body (an HTML page from a gateway) must still be reported: the body can only be read once, so
// reading it as JSON first would lose the text.
@test:Config
function testChatAsStreamSurfacesANonJsonErrorBody() returns error? {
    ModelProvider model = check streamProvider("badgateway");
    stream<ai:ChatMessageChunk, ai:Error?>|ai:Error result =
        model->chatAsStream({role: ai:USER, content: "Say hello"});

    if result !is ai:Error {
        test:assertFail("Expected a 502 to fail before the stream opens");
    }
    test:assertTrue(result is ai:LlmConnectionError, "A gateway failure is a connection error");
    test:assertTrue(result.message().includes("502"), string `Expected the status: ${result.message()}`);
    test:assertTrue(result.message().includes("Bad Gateway from the proxy"),
            string `Expected the body text: ${result.message()}`);
}

@test:Config
function testChatAsStreamSurfacesInsufficientBalance() returns error? {
    ModelProvider model = check streamProvider("insufficientbalance");
    stream<ai:ChatMessageChunk, ai:Error?>|ai:Error result =
        model->chatAsStream({role: ai:USER, content: "Say hello"});

    if result !is ai:Error {
        test:assertFail("Expected a 402 to fail before the stream opens");
    }
    test:assertTrue(result.message().includes("Insufficient Balance"),
            string `Expected the API error message: ${result.message()}`);
}

@test:Config
function testChatAsStreamSurfacesConnectionFailure() returns error? {
    ModelProvider model = check new (API_KEY, DEEPSEEK_CHAT, UNREACHABLE_SERVICE_URL);
    stream<ai:ChatMessageChunk, ai:Error?>|ai:Error result =
        model->chatAsStream({role: ai:USER, content: "Say hello"});

    test:assertTrue(result is ai:LlmConnectionError,
            "Expected an 'LlmConnectionError' when the model is unreachable");
}

@test:Config
function testGenerateAsStreamProjectsTextFragments() returns error? {
    ModelProvider model = check streamProvider("text");
    stream<string, ai:Error?> fragments = check model->generateAsStream(`Say hello`);
    string text = "";
    check from string fragment in fragments
        do {
            text += fragment;
        };
    test:assertEquals(text, "Hello world");
}

@test:Config
function testGenerateAsStreamDropsReasoningFragments() returns error? {
    // Only the answer text is streamed; the chain-of-thought is not a partial answer.
    ModelProvider model = check streamProvider("reasoning");
    stream<string, ai:Error?> fragments = check model->generateAsStream(`What is 6 times 7?`);
    string text = "";
    check from string fragment in fragments
        do {
            text += fragment;
        };
    test:assertEquals(text, "42");
}

@test:Config
function testGenerateAsStreamSurfacesConnectionFailure() returns error? {
    ModelProvider model = check new (API_KEY, DEEPSEEK_CHAT, UNREACHABLE_SERVICE_URL);
    stream<string, ai:Error?>|ai:Error result = model->generateAsStream(`Say hello`);

    test:assertTrue(result is ai:LlmConnectionError,
            "Expected an 'LlmConnectionError' when the model is unreachable");
}
