#!/usr/bin/env node

/**
 * A dependency-free GitHub Actions worker for the Spark wallpaper queue.
 *
 * The queue is written by the Android app.  This process signs in as the
 * dedicated Firebase upload-worker account, reads queued jobs through the
 * Firestore REST API, publishes the image to GitHub, then commits the catalog
 * record and queue cleanup in one Firestore commit.
 *
 * Importing this module never performs network I/O.  That is intentional: the
 * exported helpers are used by the local isolation test and by operators who
 * want to dry-run the validation code without production credentials.
 */

import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";

export const CONFIG = Object.freeze({
  projectId: "axywalls",
  repository: "imsandeshk/axywalls",
  branch: "main",
  directory: "walls",
  ownerEmail: "try.sandeshk@gmail.com",
  workerUid: "axywalls-spark-uploader",
  maxParts: 16,
  maxPartBytes: 384 * 1024,
  maxImageBytes: 6 * 1024 * 1024,
  maxJobsPerRun: 10,
  // AXY Walls' Android app calls the category mirror `collections`.
  categoryCollection: "collections",
});

const FIRESTORE_ROOT = "https://firestore.googleapis.com/v1";
const SECURE_TOKEN_URL = "https://securetoken.googleapis.com/v1/token";
const GITHUB_API = "https://api.github.com";

class WorkerError extends Error {
  constructor(message, code = "worker_error") {
    super(message);
    this.name = "WorkerError";
    this.code = code;
  }
}

function required(value, name) {
  if (typeof value !== "string" || value.trim() === "") {
    throw new WorkerError(`${name} is not configured`, "configuration");
  }
  return value.trim();
}

function safeEmail(value) {
  return typeof value === "string" && /^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(value.trim())
    ? value.trim().toLowerCase()
    : null;
}

function safeError(error) {
  // Never include HTTP response bodies or credentials in a queue document.
  const text = error instanceof WorkerError ? error.message : "The uploader failed.";
  return text
    .replace(/(?:AIza|ya29|1\/)[A-Za-z0-9._-]{12,}/gi, "[redacted]")
    .replace(/Bearer\s+\S+/gi, "Bearer [redacted]")
    .replace(/refresh_token[^\s,]*/gi, "refresh_token=[redacted]")
    .slice(0, 500);
}

function asInt(value, name, { min = 0, max = Number.MAX_SAFE_INTEGER } = {}) {
  const parsed = typeof value === "number" ? value : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < min || parsed > max) {
    throw new WorkerError(`Invalid ${name}`, "validation");
  }
  return parsed;
}

function asString(value, name, { max = 200, required: mustExist = true } = {}) {
  if (typeof value !== "string" || (mustExist && value.trim() === "") || value.length > max) {
    throw new WorkerError(`Invalid ${name}`, "validation");
  }
  return value.trim();
}

function asBool(value, name) {
  if (typeof value !== "boolean") throw new WorkerError(`Invalid ${name}`, "validation");
  return value;
}

function asTags(value) {
  if (!Array.isArray(value) || value.length > 50 || value.some(tag => typeof tag !== "string" || tag.length > 100)) {
    throw new WorkerError("Invalid tags", "validation");
  }
  return value.map(tag => tag.trim()).filter(Boolean);
}

function docIdFromName(name) {
  const id = String(name || "").split("/").at(-1);
  if (!id) throw new WorkerError("Firestore returned a document without an ID", "firestore");
  return decodeURIComponent(id);
}

function documentPath(...parts) {
  return parts.map(part => encodeURIComponent(String(part))).join("/");
}

function firestoreDocumentName(projectId, ...parts) {
  return `projects/${projectId}/databases/(default)/documents/${documentPath(...parts)}`;
}

function firestoreUrl(projectId, suffix = "") {
  return `${FIRESTORE_ROOT}/projects/${encodeURIComponent(projectId)}/databases/(default)/documents${suffix}`;
}

function githubUrl(path) {
  return `${GITHUB_API}/repos/${CONFIG.repository}/${path.replace(/^\/+/, "")}`;
}

function rawUrlForPath(path) {
  return `https://raw.githubusercontent.com/${CONFIG.repository}/${CONFIG.branch}/${path.split("/").map(encodeURIComponent).join("/")}`;
}

async function requestJson(fetchImpl, url, options, label) {
  const response = await fetchImpl(url, options);
  let body = null;
  try {
    body = await response.json();
  } catch {
    // A status-only error is safer than copying a remote response into a
    // Firestore error field or a GitHub Actions log.
  }
  if (!response.ok) {
    throw new WorkerError(`${label} failed (HTTP ${response.status})`, "remote");
  }
  return body;
}

function jsonHeaders(extra = {}) {
  return { Accept: "application/json", "Content-Type": "application/json", ...extra };
}

export async function refreshFirebaseIdToken({ fetchImpl = fetch, apiKey, refreshToken }) {
  const key = required(apiKey, "FIREBASE_WEB_API_KEY");
  const token = required(refreshToken, "FIREBASE_UPLOAD_WORKER_REFRESH_TOKEN");
  const body = new URLSearchParams({
    grant_type: "refresh_token",
    refresh_token: token,
  });
  const result = await requestJson(
    fetchImpl,
    `${SECURE_TOKEN_URL}?key=${encodeURIComponent(key)}`,
    { method: "POST", headers: { Accept: "application/json", "Content-Type": "application/x-www-form-urlencoded" }, body },
    "Firebase token refresh",
  );
  const idToken = result?.id_token;
  if (typeof idToken !== "string" || !idToken) throw new WorkerError("Firebase token refresh returned no ID token", "auth");
  return { idToken, uid: typeof result.user_id === "string" ? result.user_id : null };
}

export function fromFirestoreValue(value) {
  if (!value || typeof value !== "object") return undefined;
  if (Object.hasOwn(value, "nullValue")) return null;
  if (Object.hasOwn(value, "stringValue")) return value.stringValue;
  if (Object.hasOwn(value, "booleanValue")) return value.booleanValue;
  if (Object.hasOwn(value, "integerValue")) return Number(value.integerValue);
  if (Object.hasOwn(value, "doubleValue")) return value.doubleValue;
  if (Object.hasOwn(value, "timestampValue")) return value.timestampValue;
  if (Object.hasOwn(value, "bytesValue")) return value.bytesValue;
  if (Object.hasOwn(value, "referenceValue")) return value.referenceValue;
  if (Object.hasOwn(value, "geoPointValue")) return value.geoPointValue;
  if (Object.hasOwn(value, "arrayValue")) return (value.arrayValue.values || []).map(fromFirestoreValue);
  if (Object.hasOwn(value, "mapValue")) return Object.fromEntries(
    Object.entries(value.mapValue.fields || {}).map(([key, child]) => [key, fromFirestoreValue(child)]),
  );
  return undefined;
}

export function fromFirestoreDocument(document) {
  return Object.fromEntries(
    Object.entries(document?.fields || {}).map(([key, value]) => [key, fromFirestoreValue(value)]),
  );
}

export function toFirestoreValue(value) {
  if (value === null) return { nullValue: null };
  if (typeof value === "boolean") return { booleanValue: value };
  if (typeof value === "string") return { stringValue: value };
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new WorkerError("Non-finite Firestore number", "validation");
    return Number.isInteger(value) ? { integerValue: String(value) } : { doubleValue: value };
  }
  if (Array.isArray(value)) return { arrayValue: { values: value.map(toFirestoreValue) } };
  if (value && typeof value === "object") {
    return { mapValue: { fields: Object.fromEntries(Object.entries(value).map(([key, child]) => [key, toFirestoreValue(child)])) } };
  }
  throw new WorkerError("Unsupported Firestore value", "validation");
}

function fields(data) {
  return Object.fromEntries(Object.entries(data).map(([key, value]) => [key, toFirestoreValue(value)]));
}

function authHeaders(idToken) {
  return { Authorization: `Bearer ${idToken}` };
}

export function makeFirestoreClient({ fetchImpl = fetch, projectId = CONFIG.projectId, idToken }) {
  const token = required(idToken, "Firebase ID token");
  async function get(parts) {
    const path = `/${documentPath(...parts)}`;
    const response = await fetchImpl(firestoreUrl(projectId, path), { headers: authHeaders(token) });
    if (response.status === 404) return null;
    let body;
    try { body = await response.json(); } catch { body = null; }
    if (!response.ok) throw new WorkerError(`Firestore read failed (HTTP ${response.status})`, "firestore");
    return body;
  }
  async function list(parts, query = "") {
    const docs = [];
    let pageToken = "";
    do {
      const separator = query ? `&${query}` : "";
      const page = pageToken ? `&pageToken=${encodeURIComponent(pageToken)}` : "";
      const result = await requestJson(fetchImpl, `${firestoreUrl(projectId, `/${documentPath(...parts)}`)}?pageSize=100${separator}${page}`, { headers: authHeaders(token) }, "Firestore list");
      docs.push(...(result?.documents || []));
      pageToken = result?.nextPageToken || "";
    } while (pageToken);
    return docs;
  }
  async function runQuery(structuredQuery) {
    const result = await requestJson(
      fetchImpl,
      `${firestoreUrl(projectId)}:runQuery`,
      { method: "POST", headers: jsonHeaders(authHeaders(token)), body: JSON.stringify({ structuredQuery }) },
      "Firestore queue query",
    );
    return (Array.isArray(result) ? result : []).filter(item => item.document).map(item => item.document);
  }
  async function commit(writes) {
    return requestJson(
      fetchImpl,
      `${firestoreUrl(projectId)}:commit`,
      { method: "POST", headers: jsonHeaders(authHeaders(token)), body: JSON.stringify({ writes }) },
      "Firestore commit",
    );
  }
  return { get, list, runQuery, commit };
}

function queueQuery() {
  return {
    from: [{ collectionId: "wallpaper_uploads" }],
    where: { fieldFilter: { field: { fieldPath: "status" }, op: "EQUAL", value: { stringValue: "queued" } } },
    // Sorting is done below so this query uses only the single-field status
    // index and does not require a new status+createdAt composite index.
    limit: 100,
  };
}

async function catalogByImageUrl(db, imageUrl) {
  const documents = await db.runQuery({
    from: [{ collectionId: "wallpapers" }],
    where: { fieldFilter: { field: { fieldPath: "imageUrl" }, op: "EQUAL", value: { stringValue: imageUrl } } },
    limit: 2,
  });
  return documents;
}

function isEnabledUploaderRecord(data) {
  if (!data || data.revoked === true || data.enabled === false || data.active === false) return false;
  if (typeof data.status === "string" && ["revoked", "disabled", "inactive"].includes(data.status.toLowerCase())) return false;
  return true;
}

export async function uploaderIsAuthorized(db, email, ownerEmail = CONFIG.ownerEmail, expectedUid = null) {
  const normalized = safeEmail(email);
  if (!normalized) return false;
  if (normalized === ownerEmail.trim().toLowerCase()) return true;
  const record = await db.get(["wallpaper_uploaders", normalized]);
  if (!record) return false;
  const data = fromFirestoreDocument(record);
  if (!isEnabledUploaderRecord(data)) return false;
  return typeof data.uid !== "string" || !expectedUid || data.uid === expectedUid;
}

function detectExtension(bytes) {
  if (bytes.length >= 8 && bytes.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex"))) return "png";
  if (bytes.length >= 12 && bytes.subarray(0, 4).toString("ascii") === "RIFF" && bytes.subarray(8, 12).toString("ascii") === "WEBP") return "webp";
  if (bytes.length >= 6 && ["GIF87a", "GIF89a"].includes(bytes.subarray(0, 6).toString("ascii"))) return "gif";
  return "jpg";
}

export function decodeQueueParts(job, parts) {
  const partCount = asInt(job.partCount, "partCount", { min: 1, max: CONFIG.maxParts });
  const byIndex = new Map();
  for (const part of parts) {
    const id = docIdFromName(part.name);
    if (!/^\d+$/.test(id)) throw new WorkerError("Queue part ID must be numeric", "validation");
    const index = Number(id);
    if (!Number.isSafeInteger(index) || index < 0 || index >= partCount || byIndex.has(index)) {
      throw new WorkerError("Queue parts are incomplete or duplicated", "validation");
    }
    const data = fromFirestoreDocument(part).data;
    if (typeof data !== "string" || !/^[A-Za-z0-9+/]*={0,2}$/.test(data) || data.length % 4 !== 0) {
      throw new WorkerError(`Invalid base64 data in queue part ${index}`, "validation");
    }
    const bytes = Buffer.from(data, "base64");
    if (bytes.length > CONFIG.maxPartBytes) throw new WorkerError(`Queue part ${index} is too large`, "validation");
    byIndex.set(index, bytes);
  }
  if (byIndex.size !== partCount || [...Array(partCount).keys()].some(index => !byIndex.has(index))) {
    throw new WorkerError("Queue parts are incomplete", "validation");
  }
  const image = Buffer.concat([...Array(partCount).keys()].map(index => byIndex.get(index)));
  if (image.length === 0 || image.length > CONFIG.maxImageBytes) throw new WorkerError("Wallpaper image size is invalid", "validation");
  return image;
}

export function contentIdentity(bytes) {
  const contentSha256 = createHash("sha256").update(bytes).digest("hex");
  const gitBlobSha = createHash("sha1").update(`blob ${bytes.length}\0`).update(bytes).digest("hex");
  const extension = detectExtension(bytes);
  return { contentSha256, gitBlobSha, extension, filename: `asset_${contentSha256}.${extension}`, id: `asset_${contentSha256}` };
}

async function githubRequest(fetchImpl, token, path, options = {}, label = "GitHub request") {
  return requestJson(fetchImpl, githubUrl(path), {
    ...options,
    headers: {
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
      Authorization: `Bearer ${token}`,
      ...(options.headers || {}),
    },
  }, label);
}

export async function findExistingBlob({ fetchImpl = fetch, githubToken, gitBlobSha }) {
  const token = required(githubToken, "GITHUB_TOKEN");
  const tree = await githubRequest(fetchImpl, token, `git/trees/${encodeURIComponent(CONFIG.branch)}?recursive=1`, {}, "GitHub tree lookup");
  if (tree?.truncated) throw new WorkerError("GitHub tree was truncated; refusing an unsafe duplicate check", "github");
  const entries = (tree?.tree || []).filter(entry => entry.type === "blob" && entry.path?.startsWith(`${CONFIG.directory}/`));
  return entries.find(entry => entry.sha === gitBlobSha) || null;
}

async function publishToGitHub({ fetchImpl = fetch, githubToken, filename, bytes }) {
  const token = required(githubToken, "GITHUB_TOKEN");
  const path = `${CONFIG.directory}/${filename}`;
  const body = {
    message: `Add wallpaper: ${filename}`,
    content: bytes.toString("base64"),
    branch: CONFIG.branch,
  };
  await githubRequest(fetchImpl, token, `contents/${documentPath(CONFIG.directory, filename)}`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  }, "GitHub wallpaper publish");
  return { duplicate: false, path };
}

function millisFromCreatedAt(value) {
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value === "string") {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return Date.now();
}

function categoryId(category) {
  return category.toLowerCase().replace(/[^a-z0-9_-]+/g, "_").replace(/^_+|_+$/g, "").slice(0, 120) || "uncategorized";
}

function wallpaperMetadata(job, identity, existing, now) {
  const title = asString(job.title, "title", { max: 200 });
  const category = asString(job.category, "category", { max: 100 });
  const tags = asTags(job.tags);
  const isPro = asBool(job.isPro, "isPro");
  const width = asInt(job.width, "width", { min: 1, max: 100_000 });
  const height = asInt(job.height, "height", { min: 1, max: 100_000 });
  const imageUrl = rawUrlForPath(`${CONFIG.directory}/${identity.filename}`);
  const defaults = {
    id: identity.id,
    title,
    imageUrl,
    thumbnailUrl: imageUrl,
    category,
    tags,
    width,
    height,
    type: width === height ? "square" : width > height ? "landscape" : "portrait",
    colorHex: "#1E293B",
    isPro,
    downloads: 0,
    views: 0,
    likes: 0,
    createdAt: millisFromCreatedAt(job.createdAt) || now(),
  };
  // Existing catalog fields win.  This makes a retried job unable to replace
  // an administrator's title, category, tags, or entitlement metadata.
  return { ...defaults, ...(existing || {}) };
}

function updateWrite(name, data, updateMask = null) {
  const write = { update: { name, fields: fields(data) } };
  if (updateMask) write.updateMask = { fieldPaths: updateMask };
  return write;
}

function createWrite(name, data) {
  // Firestore's Commit API represents a create as an update with an
  // exists:false precondition. This lets a worker rule enforce create-only
  // catalog writes and makes a retry fail closed if another writer won.
  return { update: { name, fields: fields(data) }, currentDocument: { exists: false } };
}

function deleteWrite(name) {
  return { delete: name };
}

function queueStatusWrite(projectId, jobId, status, now, error = null) {
  const data = { status, completedAt: new Date(now()).toISOString() };
  if (error) data.error = safeError(error);
  const write = updateWrite(firestoreDocumentName(projectId, "wallpaper_uploads", jobId), data, Object.keys(data));
  // Keep lifecycle timestamps typed as Firestore timestamps (rather than
  // strings) so queue consumers can order and filter them naturally.
  write.update.fields.completedAt = { timestampValue: data.completedAt };
  return write;
}

function queuePartNames(projectId, jobId, count) {
  return [...Array(count).keys()].map(index => firestoreDocumentName(projectId, "wallpaper_uploads", jobId, "parts", String(index)));
}

async function markFailure(db, projectId, jobId, error, now, logger) {
  try {
    const parts = await db.list(["wallpaper_uploads", jobId, "parts"]);
    await db.commit([
      ...parts.map(part => deleteWrite(part.name)),
      queueStatusWrite(projectId, jobId, "failed", now, error),
    ]);
  } catch {
    logger({ event: "failure_status_unwritten", jobId });
  }
}

async function processJob({ db, fetchImpl, githubToken, projectId, ownerEmail, jobDocument, now, logger }) {
  const jobId = docIdFromName(jobDocument.name);
  const job = fromFirestoreDocument(jobDocument);
  try {
    const email = safeEmail(job.uploaderEmail);
    if (!email || typeof job.uploaderUid !== "string" || !job.uploaderUid.trim()) throw new WorkerError("Queue uploader identity is invalid", "validation");
    if (!(await uploaderIsAuthorized(db, email, ownerEmail, job.uploaderUid))) throw new WorkerError("Uploader access has been revoked", "authorization");
    const partDocuments = await db.list(["wallpaper_uploads", jobId, "parts"]);
    const bytes = decodeQueueParts(job, partDocuments);
    const identity = contentIdentity(bytes);
    const canonicalDocument = await db.get(["wallpapers", identity.id]);
    const existingBlob = await findExistingBlob({ fetchImpl, githubToken, gitBlobSha: identity.gitBlobSha });
    const actualPath = existingBlob?.path || `${CONFIG.directory}/${identity.filename}`;
    const exactImageMatches = await catalogByImageUrl(db, rawUrlForPath(actualPath));
    // A duplicate is only terminal once catalog metadata exists. A previous
    // run may have uploaded the blob and died before its Firestore commit;
    // that case must finish catalog publication using the existing path.
    if (canonicalDocument || exactImageMatches.length > 0) {
      if (!existingBlob) {
        await publishToGitHub({ fetchImpl, githubToken, filename: identity.filename, bytes });
      }
      const writes = [...queuePartNames(projectId, jobId, asInt(job.partCount, "partCount", { min: 1, max: CONFIG.maxParts })).map(deleteWrite), queueStatusWrite(projectId, jobId, "duplicate", now)];
      await db.commit(writes);
      logger({ event: "duplicate", jobId, filename: actualPath.slice(`${CONFIG.directory}/`.length) });
      return "duplicate";
    }
    if (!existingBlob) {
      await publishToGitHub({ fetchImpl, githubToken, filename: identity.filename, bytes });
    }
    const catalogIdentity = { ...identity, filename: actualPath.slice(`${CONFIG.directory}/`.length) };
    const wallpaper = wallpaperMetadata(job, catalogIdentity, null, now);
    const category = categoryId(wallpaper.category);
    const categoryName = firestoreDocumentName(projectId, CONFIG.categoryCollection, category);
    const categoryExisting = await db.get([CONFIG.categoryCollection, category]);
    const premiumExisting = wallpaper.isPro ? await db.get(["premium_collection", identity.id]) : null;
    const writes = [
      createWrite(firestoreDocumentName(projectId, "wallpapers", identity.id), wallpaper),
      ...(wallpaper.isPro && !premiumExisting ? [createWrite(firestoreDocumentName(projectId, "premium_collection", identity.id), wallpaper)] : []),
      ...(!categoryExisting ? [createWrite(categoryName, { id: category, name: wallpaper.category, description: `${wallpaper.category} collection` })] : []),
      ...queuePartNames(projectId, jobId, asInt(job.partCount, "partCount", { min: 1, max: CONFIG.maxParts })).map(deleteWrite),
      queueStatusWrite(projectId, jobId, "published", now),
    ];
    await db.commit(writes);
    logger({ event: "published", jobId, filename: catalogIdentity.filename });
    return "published";
  } catch (error) {
    await markFailure(db, projectId, jobId, error, now, logger);
    logger({ event: "failed", jobId, error: safeError(error) });
    return "failed";
  }
}

export async function runWorker({
  env = process.env,
  fetchImpl = fetch,
  now = Date.now,
  logger = event => console.log(JSON.stringify(event)),
} = {}) {
  const projectId = CONFIG.projectId;
  const auth = await refreshFirebaseIdToken({
    fetchImpl,
    apiKey: env.FIREBASE_WEB_API_KEY,
    refreshToken: env.FIREBASE_UPLOAD_WORKER_REFRESH_TOKEN,
  });
  if (auth.uid !== CONFIG.workerUid) {
    throw new WorkerError(`Firebase account is not the ${CONFIG.workerUid} worker`, "auth");
  }
  const { idToken } = auth;
  const githubToken = required(env.GITHUB_TOKEN, "GITHUB_TOKEN");
  const ownerEmail = safeEmail(env.FIREBASE_OWNER_EMAIL || CONFIG.ownerEmail) || CONFIG.ownerEmail;
  const db = makeFirestoreClient({ fetchImpl, projectId, idToken });
  const drain = String(env.SPARK_DRAIN || "false").toLowerCase() === "true" || String(env.SPARK_DRAIN || "") === "1";
  const maxJobs = drain ? asInt(env.SPARK_MAX_JOBS || CONFIG.maxJobsPerRun, "SPARK_MAX_JOBS", { min: 1, max: 100 }) : 1;
  const documents = (await db.runQuery(queueQuery()))
    .sort((left, right) => millisFromCreatedAt(fromFirestoreDocument(left).createdAt) - millisFromCreatedAt(fromFirestoreDocument(right).createdAt))
    .slice(0, maxJobs);
  const outcomes = [];
  for (const document of documents) {
    outcomes.push(await processJob({ db, fetchImpl, githubToken, projectId, ownerEmail, jobDocument: document, now, logger }));
  }
  logger({ event: "complete", queued: documents.length, outcomes });
  return outcomes;
}

function isMainModule() {
  if (!process.argv[1]) return false;
  try { return import.meta.url === pathToFileURL(process.argv[1]).href; } catch { return false; }
}

if (isMainModule()) {
  runWorker().catch(error => {
    console.error(JSON.stringify({ event: "fatal", error: safeError(error) }));
    process.exitCode = 1;
  });
}

