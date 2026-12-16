export const MODEL_RETRY_MAX_ATTEMPTS = 3;
export const MODEL_RETRY_DELAYS_MS = [2000, 5000] as const;

export function isRetryableModelHttpStatus(status: number | undefined): boolean {
    return status === 429 || status === 502 || status === 503 || status === 504 || status === 529;
}

export function isRetryableModelStreamText(text: string): boolean {
    const normalized = text.toLowerCase();
    return normalized.includes("server_is_overloaded")
        || normalized.includes("overloaded")
        || normalized.includes("temporarily unavailable")
        || normalized.includes("service unavailable");
}

export function modelRetryDelayMs(attempt: number): number {
    return MODEL_RETRY_DELAYS_MS[Math.max(0, Math.min(attempt - 1, MODEL_RETRY_DELAYS_MS.length - 1))] ?? 5000;
}

export function retryAfterDelayMs(value: string | null, fallbackMs: number): number {
    if (!value) return fallbackMs;
    const seconds = Number(value);
    if (Number.isFinite(seconds)) return Math.max(0, Math.min(30_000, Math.ceil(seconds * 1000)));
    const timestamp = Date.parse(value);
    return Number.isFinite(timestamp) ? Math.max(0, Math.min(30_000, timestamp - Date.now())) : fallbackMs;
}

export function isModelRetryExhausted(attempt: number): boolean {
    return attempt >= MODEL_RETRY_MAX_ATTEMPTS;
}
