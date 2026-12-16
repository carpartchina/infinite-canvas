import assert from "node:assert/strict";
import test from "node:test";
import { isRetryableModelHttpStatus, isRetryableModelStreamText, modelRetryDelayMs, retryAfterDelayMs } from "@infinite-canvas/shared/model-retry";

test("retry policy covers transient overload statuses", () => {
    for (const status of [429, 502, 503, 504, 529]) assert.equal(isRetryableModelHttpStatus(status), true);
    for (const status of [400, 401, 404, 422]) assert.equal(isRetryableModelHttpStatus(status), false);
});

test("retry policy recognizes overload stream markers", () => {
    assert.equal(isRetryableModelStreamText("server_is_overloaded"), true);
    assert.equal(isRetryableModelStreamText("Our servers are currently overloaded"), true);
    assert.equal(isRetryableModelStreamText("invalid_api_key"), false);
});

test("retry delay uses bounded exponential intervals", () => {
    assert.deepEqual([modelRetryDelayMs(1), modelRetryDelayMs(2), modelRetryDelayMs(3)], [2000, 5000, 5000]);
});

test("retry-after is bounded and falls back for invalid values", () => {
    assert.equal(retryAfterDelayMs("2", 5000), 2000);
    assert.equal(retryAfterDelayMs("invalid", 5000), 5000);
    assert.equal(retryAfterDelayMs("999", 5000), 30000);
});
