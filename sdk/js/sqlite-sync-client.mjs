/**
 * sqlite-sync-client.mjs - Zero-dependency JS/ESM client SDK for sqlite-sync-core.
 * Works in Node.js 18+ and modern browsers using standard fetch & WebSocket APIs.
 */

export class SqliteSyncClient {
  /**
   * @param {object} opts
   * @param {string} opts.baseUrl - Server base URL, e.g. "http://127.0.0.1:8000"
   * @param {string} opts.deviceId - 32-char hex device UUID
   * @param {string} [opts.apiKey] - Per-device API key (X-API-Key) or shared token
   * @param {number} [opts.timeoutMs=15000]
   */
  constructor({ baseUrl, deviceId, apiKey, timeoutMs = 15000 }) {
    if (!baseUrl) throw new Error("baseUrl is required");
    if (!deviceId || deviceId.length !== 32) {
      throw new Error("deviceId must be a 32-character hex string");
    }
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.deviceId = deviceId;
    this.apiKey = apiKey || "";
    this.timeoutMs = timeoutMs;
    this.remoteVectorClock = {};
  }

  _headers() {
    const h = {
      "Content-Type": "application/json",
      "X-Sync-Device-Id": this.deviceId,
    };
    if (this.apiKey) {
      h["X-API-Key"] = this.apiKey;
    }
    return h;
  }

  async _request(method, path, body) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), this.timeoutMs);
    try {
      const res = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers: this._headers(),
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: ctrl.signal,
      });
      const text = await res.text();
      let data = null;
      try {
        data = text ? JSON.parse(text) : null;
      } catch {
        data = { raw: text };
      }
      if (!res.ok) {
        const err = new Error(data?.detail || `HTTP ${res.status}`);
        err.status = res.status;
        err.body = data;
        throw err;
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }

  async health() {
    return this._request("GET", "/sync/health");
  }

  async ready() {
    return this._request("GET", "/sync/ready");
  }

  async handshake(vectorClock = {}, schemaVersion = 1) {
    const data = await this._request("POST", "/sync/handshake", {
      device_id: this.deviceId,
      vector_clock: vectorClock,
      schema_version: schemaVersion,
    });
    this.remoteVectorClock = data.vector_clock || {};
    return data;
  }

  async push(operations = [], bundleId = null) {
    const payload = {
      device_id: this.deviceId,
      operations,
    };
    if (bundleId) payload.bundle_id = bundleId;
    return this._request("POST", "/sync/push", payload);
  }

  async pull(sinceVectorClock = {}, limit = 1000) {
    return this._request("POST", "/sync/pull", {
      device_id: this.deviceId,
      since_vector_clock: sinceVectorClock,
      limit,
    });
  }

  async listConflicts() {
    return this._request("GET", "/sync/conflicts");
  }

  async agentCard() {
    return this._request("GET", "/sync/agent-card");
  }

  async licenseInfo() {
    return this._request("GET", "/sync/license");
  }

  async auditPubkey() {
    return this._request("GET", "/sync/audit/pubkey");
  }

  async auditVerify() {
    return this._request("GET", "/sync/audit/verify");
  }

  async auditExport() {
    return this._request("GET", "/sync/audit/export");
  }

  async metrics() {
    const data = await this._request("GET", "/sync/metrics");
    return typeof data?.raw === "string" ? data.raw : data;
  }

  wsUrl() {
    return `${this.baseUrl.replace(/^http/, "ws")}/ws/sync`;
  }
}

export default SqliteSyncClient;
