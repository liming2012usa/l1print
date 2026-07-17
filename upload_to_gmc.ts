import { readFile, mkdir } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import DatabaseConstructor from 'better-sqlite3';
import { google, content_v2_1 } from 'googleapis';
import type { JWTInput } from 'google-auth-library';
import { parseStringPromise } from 'xml2js';
import he from 'he';
import dotenv from 'dotenv';

type SchemaProduct = content_v2_1.Schema$Product;

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

initializeEnv();

interface CliOptions {
  xmlPath: string;
  metaPath: string;
  dryRun: boolean;
  limit?: number;
  batchSize: number;
  refreshMaxAgeMs: number;
  confirmDelayMs: number;
  includeDescriptionInInference: boolean;
}

type GenderValue = 'male' | 'female' | 'unisex';
type AgeGroupValue = 'newborn' | 'infant' | 'toddler' | 'kids' | 'adult';

interface MappingOptions {
  baseStoreUrl: string;
  productPathTemplate: string;
  assetBaseUrl: string;
  contentLanguage: string;
  targetCountry: string;
  channel: 'online' | 'local';
  priceCurrency: string;
  defaultAvailability: string;
  defaultCondition: string;
  defaultGpc?: string;
}

interface InferenceOptions {
  includeDescription: boolean;
}

interface FeedProduct {
  id?: string;
  name?: string;
  description?: string;
  code?: string;
  default_color_id?: string;
  price?: string;
  cheapest_price?: string;
  manufacturer_id?: string;
  type_id?: string;
  images?: {
    image?: FeedImage | FeedImage[];
  };
  sizes?: {
    size?: FeedSize | FeedSize[];
  };
  colors?: {
    color?: FeedColor | FeedColor[];
  };
  views?: {
    view?: FeedView | FeedView[];
  };
  categories?: {
    category?: FeedProductCategory | FeedProductCategory[];
  };
  [key: string]: unknown;
}

interface FeedImage {
  type?: string;
  src?: string;
}

interface FeedSize {
  id?: string;
  name?: string;
  value?: string;
  size_label_1?: string;
  size_label_2?: string;
  selected?: string;
}

interface FeedColor {
  id?: string;
  name?: string;
  color_id?: string;
  clr?: FeedClr | FeedClr[];
}

interface FeedClr {
  name?: string;
  html?: string;
}

interface FeedView {
  name?: string;
  image_url?: string;
}

type ImageCategory = 'front' | 'back' | 'other';

interface FeedProductCategory {
  id?: string;
  category_id?: string;
}

interface MetaCategory {
  id?: string;
  name?: string;
  description?: string;
  category?: MetaCategory | MetaCategory[];
}

interface MetaManufacturer {
  id?: string;
  name?: string;
}

interface CachedVariantRecord {
  offerId: string;
  itemGroupId?: string;
  hash: string;
  updatedAt: number;
}

interface UploadQueueItem {
  product: SchemaProduct;
  hash: string;
}

interface UploadReport {
  planned: number;
  success: number;
  failed: number;
}

interface DeleteReport {
  planned: number;
  deleted: number;
  alreadyGone: number;
  failed: number;
}

const DEFAULT_XML_PATH = path.resolve(__dirname, 'data_feeds', 'products.xml');
const DEFAULT_META_PATH = path.resolve(__dirname, 'data_feeds', 'meta_data.xml');
const DB_PATH = path.resolve(__dirname, '.cache', 'gmc-sync.db');
const COLOR_ATTRIBUTE_MAX_LENGTH = 100;
const MAX_VARIANT_IMAGE_COUNT = 11;
const PREFERRED_IMAGE_SIZE_ID = '13';
const API_REQUEST_TIMEOUT_MS = 60_000;
const RETRY_BASE_DELAY_MS = 10_000;
const RETRY_MAX_DELAY_MS = 120_000;
// products.custombatch packs many operations into a single API round-trip.
// Google accepts large batches; we keep a conservative default and a hard cap.
const DEFAULT_BATCH_SIZE = 500;
const MAX_BATCH_SIZE = 1000;
// GMC products expire ~30 days after their last insert/update. Re-upload
// unchanged products once they are older than this so they never lapse. Kept
// safely under 30 days; requires the sync to run at least every few days.
const DEFAULT_REFRESH_DAYS = 25;
const MS_PER_DAY = 24 * 60 * 60 * 1000;
// Countdown shown before the first mutating call so you can eyeball the plan
// and Ctrl+C to abort. Set to 0 (or --yes) for unattended/cron runs.
const DEFAULT_CONFIRM_DELAY_SECONDS = 10;
const MAX_CONFIRM_DELAY_SECONDS = 120;
const DEFAULT_GENDER: GenderValue = 'male';
const DEFAULT_KIDS_GENDER: GenderValue = 'unisex';
const DEFAULT_AGE_GROUP: AgeGroupValue = 'adult';
const MAX_PRODUCT_TITLE_LENGTH = 150;
const TITLE_COLOR_SEPARATOR = ' - ';
const TITLE_MULTI_COLOR_SUFFIX = ' & More Colors';
const TITLE_MULTIPLE_COLORS_FALLBACK = `${TITLE_COLOR_SEPARATOR}Multiple Colors`;

const COLOR_RED = '\x1b[31m';
const COLOR_RESET = '\x1b[0m';

function colorizeRed(message: string): string {
  return `${COLOR_RED}${message}${COLOR_RESET}`;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, label: string): Promise<T> {
  let timeoutId: NodeJS.Timeout | undefined;
  const timeout = new Promise<T>((_, reject) => {
    timeoutId = setTimeout(() => {
      const error = new Error(`Request timed out after ${timeoutMs}ms (${label})`);
      (error as NodeJS.ErrnoException).code = 'ETIMEDOUT';
      reject(error);
    }, timeoutMs);
  });
  return Promise.race([promise, timeout]).finally(() => {
    if (timeoutId) {
      clearTimeout(timeoutId);
    }
  });
}

function getRetryDelayMs(attempt: number): number {
  const delay = RETRY_BASE_DELAY_MS * Math.pow(2, attempt);
  return Math.min(delay, RETRY_MAX_DELAY_MS);
}

const FORCE_EXIT_ARM_DELAY_MS = 500;
let stopRequested = false;
let forceExitArmed = false;
let forceExitTimer: NodeJS.Timeout | undefined;

function armForceExit() {
  if (forceExitTimer) {
    clearTimeout(forceExitTimer);
  }
  forceExitTimer = setTimeout(() => {
    forceExitArmed = true;
  }, FORCE_EXIT_ARM_DELAY_MS);
}

process.on('SIGINT', () => {
  if (!stopRequested) {
    stopRequested = true;
    forceExitArmed = false;
    armForceExit();
    console.log('\nInterrupt received. Finishing current task before exiting... (press Ctrl+C again to force quit)');
    return;
  }
  if (!forceExitArmed) {
    return;
  }
  console.log('\nForce exiting.');
  process.exit(1);
});

function isStopRequested(): boolean {
  return stopRequested;
}

function initializeEnv() {
  const searchPaths = [
    path.resolve(process.cwd(), '.env'),
    path.resolve(__dirname, '.env'),
    path.resolve(__dirname, '..', '.env'),
  ];
  const seen = new Set<string>();

  for (const envPath of searchPaths) {
    if (seen.has(envPath)) continue;
    seen.add(envPath);
    const result = dotenv.config({ path: envPath });
    if (!result.error) {
      console.log(`Loaded environment variables from ${envPath}`);
      break;
    }
    const error = result.error as NodeJS.ErrnoException | undefined;
    if (error && error.code && error.code !== 'ENOENT') {
      console.warn(`Failed to load environment file at ${envPath}:`, error);
    }
  }
}

function parseCliArgs(args: string[]): CliOptions {
  let xmlPath = DEFAULT_XML_PATH;
  let metaPath = DEFAULT_META_PATH;
  let dryRun = false;
  let limit: number | undefined;
  let batchSize = parseBatchSize(process.env.GMC_BATCH_SIZE) ?? DEFAULT_BATCH_SIZE;
  let refreshDays = parseRefreshDays(process.env.GMC_REFRESH_DAYS) ?? DEFAULT_REFRESH_DAYS;
  let confirmDelaySeconds = parseConfirmDelaySeconds(process.env.GMC_CONFIRM_DELAY) ?? DEFAULT_CONFIRM_DELAY_SECONDS;
  let includeDescriptionInInference = false;

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];

    if (arg === '--xml' && args[i + 1]) {
      xmlPath = resolvePath(args[i + 1]);
      i += 1;
    } else if (arg.startsWith('--xml=')) {
      const [, value] = arg.split('=');
      xmlPath = resolvePath(value);
    } else if (arg === '--meta' && args[i + 1]) {
      metaPath = resolvePath(args[i + 1]);
      i += 1;
    } else if (arg.startsWith('--meta=')) {
      const [, value] = arg.split('=');
      metaPath = resolvePath(value);
    } else if (arg === '--dry-run') {
      dryRun = true;
    } else if (arg === '--infer-description') {
      includeDescriptionInInference = true;
    } else if (arg === '--no-infer-description') {
      includeDescriptionInInference = false;
    } else if (arg === '--limit' && args[i + 1]) {
      limit = parseLimit(args[i + 1]);
      i += 1;
    } else if (arg.startsWith('--limit=')) {
      const [, value] = arg.split('=');
      limit = parseLimit(value);
    } else if (arg === '--batch-size' && args[i + 1]) {
      batchSize = parseBatchSize(args[i + 1]) ?? batchSize;
      i += 1;
    } else if (arg.startsWith('--batch-size=')) {
      const [, value] = arg.split('=');
      batchSize = parseBatchSize(value) ?? batchSize;
    } else if (arg === '--refresh-days' && args[i + 1]) {
      refreshDays = parseRefreshDays(args[i + 1]) ?? refreshDays;
      i += 1;
    } else if (arg.startsWith('--refresh-days=')) {
      const [, value] = arg.split('=');
      refreshDays = parseRefreshDays(value) ?? refreshDays;
    } else if (arg === '--confirm-delay' && args[i + 1]) {
      confirmDelaySeconds = parseConfirmDelaySeconds(args[i + 1]) ?? confirmDelaySeconds;
      i += 1;
    } else if (arg.startsWith('--confirm-delay=')) {
      const [, value] = arg.split('=');
      confirmDelaySeconds = parseConfirmDelaySeconds(value) ?? confirmDelaySeconds;
    } else if (arg === '--yes' || arg === '-y' || arg === '--no-wait') {
      confirmDelaySeconds = 0;
    }
  }

  return {
    xmlPath,
    metaPath,
    dryRun,
    limit,
    batchSize,
    refreshMaxAgeMs: refreshDays * MS_PER_DAY,
    confirmDelayMs: confirmDelaySeconds * 1000,
    includeDescriptionInInference,
  };
}

function resolvePath(inputPath?: string): string {
  if (!inputPath) {
    return DEFAULT_XML_PATH;
  }
  return path.isAbsolute(inputPath)
    ? inputPath
    : path.resolve(process.cwd(), inputPath);
}

function parseLimit(value?: string): number | undefined {
  if (!value) return undefined;
  const parsed = Number(value);
  if (Number.isFinite(parsed) && parsed > 0) {
    return parsed;
  }
  return undefined;
}

function parseBatchSize(value?: string): number | undefined {
  if (!value) return undefined;
  const parsed = Number(value);
  if (Number.isFinite(parsed) && parsed >= 1) {
    return Math.min(Math.floor(parsed), MAX_BATCH_SIZE);
  }
  return undefined;
}

function parseRefreshDays(value?: string): number | undefined {
  if (!value) return undefined;
  const parsed = Number(value);
  // Must stay under GMC's ~30-day expiry to be useful.
  if (Number.isFinite(parsed) && parsed >= 1 && parsed < 30) {
    return parsed;
  }
  return undefined;
}

function parseConfirmDelaySeconds(value?: string): number | undefined {
  if (value === undefined || value === '') return undefined;
  const parsed = Number(value);
  if (Number.isFinite(parsed) && parsed >= 0) {
    return Math.min(Math.floor(parsed), MAX_CONFIRM_DELAY_SECONDS);
  }
  return undefined;
}

// Counts down before the first mutating call, letting the user read the plan
// and Ctrl+C to abort. Returns false if a stop was requested during the wait.
async function waitBeforeMutating(delayMs: number): Promise<boolean> {
  let remaining = Math.ceil(delayMs / 1000);
  while (remaining > 0) {
    if (isStopRequested()) return false;
    process.stdout.write(
      colorizeRed(`\rStarting in ${remaining}s... press Ctrl+C now to abort   `),
    );
    await sleep(1000);
    remaining -= 1;
  }
  process.stdout.write(`\r${' '.repeat(50)}\r`);
  return !isStopRequested();
}

// Decides whether a feed variant must be (re)uploaded: when it is new, when its
// content changed, or when the cached copy is old enough that GMC would soon
// expire it. The age check is what keeps unchanged products from lapsing.
function shouldReuploadVariant(
  cached: CachedVariantRecord | undefined,
  hash: string,
  refreshMaxAgeMs: number,
  now: number,
): boolean {
  if (!cached) return true;
  if (cached.hash !== hash) return true;
  return now - cached.updatedAt >= refreshMaxAgeMs;
}

async function loadFeedProducts(xmlPath: string): Promise<FeedProduct[]> {
  const xmlContent = await readFile(xmlPath, 'utf-8');
  const parsed = await parseStringPromise(xmlContent, {
    explicitArray: false,
    mergeAttrs: true,
    trim: true,
  });

  const rawProducts = parsed?.products?.product;
  if (!rawProducts) {
    return [];
  }

  return Array.isArray(rawProducts) ? rawProducts : [rawProducts];
}

function getEnvVar(name: string, fallback?: string): string {
  const value = process.env[name];
  if (value && value.trim()) {
    return value.trim();
  }
  if (fallback !== undefined) {
    return fallback;
  }
  throw new Error(`Missing required environment variable: ${name}`);
}


function ensureAbsoluteUrl(baseUrl: string, candidate?: string): string | undefined {
  if (!candidate) return undefined;
  try {
    if (/^https?:\/\//i.test(candidate)) {
      return candidate;
    }
    const normalizedBase = baseUrl.endsWith('/')
      ? baseUrl
      : `${baseUrl}/`;
    const relative = candidate.startsWith('/')
      ? candidate.slice(1)
      : candidate;
    return new URL(relative, normalizedBase).toString();
  } catch (error) {
    console.warn(`Unable to build absolute URL from '${candidate}':`, error);
    return undefined;
  }
}

function slugify(value?: string): string {
  if (!value) return '';
  return value
    .normalize('NFKD')
    .replace(/[^\w\s-]/g, '')
    .trim()
    .replace(/[\s_-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .toLowerCase();
}

function applyTemplate(template: string, product: FeedProduct): string {
  return template
    .replace(/{id}/gi, encodeURIComponent(product.id ?? ''))
    .replace(/{code}/gi, encodeURIComponent(product.code ?? ''))
    .replace(/{nameSlug}/gi, encodeURIComponent(slugify(product.name)));
}

function sanitizeDescription(description?: string): string {
  if (!description) return '';
  const decoded = he.decode(description);
  const withLineBreaks = decoded
    .replace(/<\s*br\s*\/?>/gi, '\n')
    .replace(/<\/\s*(p|div|h\d)\s*>/gi, '\n')
    .replace(/<\s*(p|div|h\d)[^>]*>/gi, '\n')
    .replace(/<\s*li[^>]*>\s*/gi, '\n• ')
    .replace(/<\/\s*li\s*>/gi, '')
    .replace(/<\/\s*(ul|ol)\s*>/gi, '\n');

  const withoutTags = withLineBreaks.replace(/<[^>]*>/g, ' ');

  return withoutTags
    .split('\n')
    .map((line) => line.replace(/\s+/g, ' ').trim())
    .filter((line) => line.length > 0)
    .join('\n');
}

function buildTitleWithBrand(title: string, brand?: string): string {
  const normalizedTitle = title.trim();
  const normalizedBrand = brand?.trim();
  if (!normalizedBrand) {
    return normalizedTitle;
  }
  if (normalizedTitle.toLowerCase().includes(normalizedBrand.toLowerCase())) {
    return normalizedTitle;
  }
  return `${normalizedBrand} ${normalizedTitle}`;
}

function buildTitleWithColor(
  baseTitle: string,
  colorLabel: string | undefined,
  colorEntries: FeedColor[],
  primaryImageLink?: string,
  imageLinks: string[] = [],
): string {
  const normalizedBaseTitle = baseTitle.trim();
  if (!normalizedBaseTitle) {
    return normalizedBaseTitle;
  }

  let colorSuffix: string | undefined;
  const normalizedLabel = (colorLabel ?? '').trim().toLowerCase();
  const titleColorEntries = normalizedLabel === 'multicolor'
    ? getMulticolorTitleEntries(colorEntries)
    : colorEntries;
  if (titleColorEntries.length > 1) {
    const firstImageColor = resolveColorLabelFromImageUrls(imageLinks, titleColorEntries)
      ?? resolveColorLabelFromImageUrl(primaryImageLink, titleColorEntries);
    const firstColor = firstImageColor ?? buildColorLabel(titleColorEntries[0]) ?? colorLabel;
    if (firstColor) {
      colorSuffix = `${firstColor}${TITLE_MULTI_COLOR_SUFFIX}`;
    } else {
      colorSuffix = 'Multiple Colors';
    }
  } else if (titleColorEntries.length === 1) {
    colorSuffix = buildColorLabel(titleColorEntries[0]) ?? colorLabel;
  } else if (colorEntries.length > 1) {
    const firstImageColor = resolveColorLabelFromImageUrls(imageLinks, colorEntries)
      ?? resolveColorLabelFromImageUrl(primaryImageLink, colorEntries);
    const firstColor = firstImageColor ?? buildColorLabel(colorEntries[0]) ?? colorLabel;
    if (firstColor) {
      colorSuffix = `${firstColor}${TITLE_MULTI_COLOR_SUFFIX}`;
    } else {
      colorSuffix = 'Multiple Colors';
    }
  } else if (colorEntries.length === 1) {
    colorSuffix = buildColorLabel(colorEntries[0]) ?? colorLabel;
  } else if (colorLabel) {
    colorSuffix = colorLabel;
  }

  if (!colorSuffix) {
    return normalizedBaseTitle;
  }

  const preferredTitle = `${normalizedBaseTitle}${TITLE_COLOR_SEPARATOR}${colorSuffix}`;
  if (preferredTitle.length <= MAX_PRODUCT_TITLE_LENGTH) {
    return preferredTitle;
  }

  return buildTitleWithMultipleColorsFallback(normalizedBaseTitle);
}

function buildTitleWithMultipleColorsFallback(baseTitle: string): string {
  const normalizedBaseTitle = baseTitle.trim();
  const fallbackTitle = `${normalizedBaseTitle}${TITLE_MULTIPLE_COLORS_FALLBACK}`;
  if (fallbackTitle.length <= MAX_PRODUCT_TITLE_LENGTH) {
    return fallbackTitle;
  }

  const maxBaseLength = MAX_PRODUCT_TITLE_LENGTH - TITLE_MULTIPLE_COLORS_FALLBACK.length;
  if (maxBaseLength <= 0) {
    return TITLE_MULTIPLE_COLORS_FALLBACK.trim().slice(0, MAX_PRODUCT_TITLE_LENGTH);
  }
  const trimmedBase = normalizedBaseTitle.slice(0, maxBaseLength).trim();
  if (!trimmedBase) {
    return TITLE_MULTIPLE_COLORS_FALLBACK.trim().slice(0, MAX_PRODUCT_TITLE_LENGTH);
  }
  return `${trimmedBase}${TITLE_MULTIPLE_COLORS_FALLBACK}`;
}

function getMulticolorTitleEntries(entries: FeedColor[]): FeedColor[] {
  const filtered = entries.filter((entry) => {
    const tokens = getColorNameTokens(entry);
    if (!tokens.length) {
      return true;
    }
    return !tokens.some((token) =>
      Boolean(
        matchColorKeyword(token, NEUTRAL_COLOR_KEYWORDS)
        || matchColorKeyword(token, BLUE_COLOR_KEYWORDS),
      ),
    );
  });
  return filtered.length ? filtered : entries;
}

function resolveColorLabelFromImageUrl(
  imageUrl: string | undefined,
  colorEntries: FeedColor[],
): string | undefined {
  if (!imageUrl || !colorEntries.length) {
    return undefined;
  }
  for (const entry of colorEntries) {
    const colorId = entry.color_id ?? entry.id;
    if (!colorId) {
      continue;
    }
    if (imageUrl.includes(`/${colorId}/`)) {
      return buildColorLabel(entry);
    }
  }
  return undefined;
}

function resolveColorLabelFromImageUrls(
  imageUrls: string[],
  colorEntries: FeedColor[],
): string | undefined {
  for (const imageUrl of imageUrls) {
    const match = resolveColorLabelFromImageUrl(imageUrl, colorEntries);
    if (match) {
      return match;
    }
  }
  return undefined;
}

function toArray<T>(value: T | T[] | undefined): T[] {
  if (!value) return [];
  return Array.isArray(value) ? value : [value];
}

interface MetaDataMaps {
  categories: Record<string, string>;
  manufacturers: Record<string, string>;
}

async function loadMetaDataMaps(metaPath: string): Promise<MetaDataMaps> {
  try {
    const xmlContent = await readFile(metaPath, 'utf-8');
    const parsed = await parseStringPromise(xmlContent, {
      explicitArray: false,
      mergeAttrs: true,
      trim: true,
    });

    const categoryMap: Record<string, string> = {};
    const manufacturerMap: Record<string, string> = {};

    const rootCategories = parsed?.meta?.categories?.category;
    if (rootCategories) {
      const walk = (node: MetaCategory, trail: string[]) => {
        if (!node) return;
        const name = (node.name || '').trim();
        const nextTrail = name ? [...trail, name] : trail;
        if (node.id) {
          const pathLabel = nextTrail.length ? nextTrail.join(' > ') : name || node.id;
          categoryMap[node.id] = pathLabel;
        }
        toArray(node.category as MetaCategory | MetaCategory[] | undefined).forEach((child) =>
          walk(child, nextTrail),
        );
      };

      toArray(rootCategories as MetaCategory | MetaCategory[]).forEach((category) =>
        walk(category, []),
      );
    }

    const manufacturerEntries = toArray(parsed?.meta?.manufacturers?.manufacturer as MetaManufacturer | MetaManufacturer[] | undefined);
    for (const entry of manufacturerEntries) {
      if (!entry?.id) continue;
      const name = (entry.name || '').trim();
      if (name) {
        manufacturerMap[entry.id] = name;
      }
    }

    return { categories: categoryMap, manufacturers: manufacturerMap };
  } catch (error) {
    console.warn(`Unable to load metadata from ${metaPath}:`, error instanceof Error ? error.message : error);
    return { categories: {}, manufacturers: {} };
  }
}

type SqliteDatabase = InstanceType<typeof DatabaseConstructor>;

let dbInstance: SqliteDatabase | null = null;

async function getDatabase(): Promise<SqliteDatabase> {
  if (dbInstance) {
    return dbInstance;
  }
  await mkdir(path.dirname(DB_PATH), { recursive: true });
  const instance = new DatabaseConstructor(DB_PATH);
  instance.pragma('journal_mode = WAL');
  instance.exec(`
    CREATE TABLE IF NOT EXISTS product_variants (
      offer_id TEXT PRIMARY KEY,
      item_group_id TEXT,
      hash TEXT NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);
  dbInstance = instance;
  return instance;
}

function loadCachedVariants(db: SqliteDatabase): Map<string, CachedVariantRecord> {
  const stmt = db.prepare('SELECT offer_id AS offerId, item_group_id AS itemGroupId, hash, updated_at AS updatedAt FROM product_variants');
  const rows = stmt.all() as CachedVariantRecord[];
  const map = new Map<string, CachedVariantRecord>();
  for (const row of rows) {
    map.set(row.offerId, row);
  }
  return map;
}

function upsertVariantRecord(db: SqliteDatabase, record: CachedVariantRecord): void {
  const stmt = db.prepare(`
    INSERT INTO product_variants (offer_id, item_group_id, hash, updated_at)
    VALUES (@offerId, @itemGroupId, @hash, @updatedAt)
    ON CONFLICT(offer_id) DO UPDATE SET
      item_group_id=excluded.item_group_id,
      hash=excluded.hash,
      updated_at=excluded.updated_at
  `);
  stmt.run(record);
}

function upsertVariantRecords(db: SqliteDatabase, records: CachedVariantRecord[]): void {
  if (!records.length) return;
  // Wrap the batch in a single transaction so a chunk of upserts is one fsync.
  db.exec('BEGIN');
  try {
    for (const row of records) {
      upsertVariantRecord(db, row);
    }
    db.exec('COMMIT');
  } catch (error) {
    db.exec('ROLLBACK');
    throw error;
  }
}

function deleteVariantRecords(db: SqliteDatabase, offerIds: string[]): void {
  if (!offerIds.length) return;
  const stmt = db.prepare('DELETE FROM product_variants WHERE offer_id = ?');
  for (const offerId of offerIds) {
    stmt.run(offerId);
  }
}

function hashProduct(product: SchemaProduct): string {
  const payload = {
    offerId: product.offerId,
    itemGroupId: product.itemGroupId,
    title: product.title,
    description: product.description,
    link: product.link,
    imageLink: product.imageLink,
    additionalImageLinks: product.additionalImageLinks,
    contentLanguage: product.contentLanguage,
    targetCountry: product.targetCountry,
    channel: product.channel,
    availability: product.availability,
    condition: product.condition,
    price: product.price,
    brand: product.brand,
    mpn: product.mpn,
    googleProductCategory: product.googleProductCategory,
    customLabel0: product.customLabel0,
    sizes: product.sizes,
    color: product.color,
    gender: product.gender,
    ageGroup: product.ageGroup,
    productTypes: product.productTypes,
  };
  return createHash('sha256').update(JSON.stringify(payload)).digest('hex');
}

function createRestProductId(offerId: string, mapping: MappingOptions): string {
  return `${mapping.channel}:${mapping.contentLanguage}:${mapping.targetCountry}:${offerId}`;
}

// Sends a single products.custombatch request, retrying the whole batch on
// transient network failures (the same policy the per-item loops used). Returns
// the per-entry results, or null when the request failed for a non-retryable
// reason (or a stop was requested) so the caller can leave local state untouched.
async function runProductsCustomBatch(
  contentApi: content_v2_1.Content,
  entries: content_v2_1.Schema$ProductsCustomBatchRequestEntry[],
  label: string,
): Promise<content_v2_1.Schema$ProductsCustomBatchResponseEntry[] | null> {
  let attempt = 0;
  while (true) {
    if (isStopRequested()) {
      return null;
    }
    try {
      const response = await withTimeout(
        contentApi.products.custombatch({ requestBody: { entries } }),
        API_REQUEST_TIMEOUT_MS,
        label,
      );
      return response.data.entries ?? [];
    } catch (error) {
      logApiError(`${label} request failed`, error);
      if (!isNetworkError(error)) {
        return null;
      }
      const delayMs = getRetryDelayMs(attempt);
      attempt += 1;
      console.error(
        colorizeRed(`Network issue detected. Retrying ${label} in ${Math.round(delayMs / 1000)}s...`),
      );
      await sleep(delayMs);
    }
  }
}

function indexBatchResults(
  entries: content_v2_1.Schema$ProductsCustomBatchResponseEntry[],
): Map<number, content_v2_1.Schema$ProductsCustomBatchResponseEntry> {
  const byId = new Map<number, content_v2_1.Schema$ProductsCustomBatchResponseEntry>();
  for (const entry of entries) {
    if (typeof entry.batchId === 'number') {
      byId.set(entry.batchId, entry);
    }
  }
  return byId;
}

async function deleteStaleProducts(
  offerIds: string[],
  merchantId: string,
  mappingOptions: MappingOptions,
  contentApi: content_v2_1.Content,
  db: SqliteDatabase,
  dryRun: boolean,
  batchSize: number,
): Promise<DeleteReport> {
  const report: DeleteReport = { planned: offerIds.length, deleted: 0, alreadyGone: 0, failed: 0 };
  if (!offerIds.length) {
    return report;
  }

  const total = offerIds.length;
  for (let start = 0; start < total; start += batchSize) {
    if (isStopRequested()) {
      console.log('Stop requested. Halting product deletion loop.');
      break;
    }
    const chunk = offerIds.slice(start, start + batchSize);

    if (dryRun) {
      chunk.forEach((offerId, i) => {
        const restId = createRestProductId(offerId, mappingOptions);
        console.log(`[dry-run] (${start + i + 1}/${total}) Would delete product ${restId}`);
      });
      continue;
    }

    const entries: content_v2_1.Schema$ProductsCustomBatchRequestEntry[] = chunk.map((offerId, i) => ({
      batchId: i,
      merchantId,
      method: 'delete',
      productId: createRestProductId(offerId, mappingOptions),
    }));

    const results = await runProductsCustomBatch(
      contentApi,
      entries,
      `delete batch ${start + 1}-${start + chunk.length} of ${total}`,
    );
    if (results === null) {
      // Whole request failed (non-retryable) or a stop was requested. Errors are
      // already logged; leave local records intact so the next run retries them.
      continue;
    }

    const resultById = indexBatchResults(results);
    const purgeable: string[] = [];
    for (let i = 0; i < chunk.length; i += 1) {
      const offerId = chunk[i];
      const restId = entries[i].productId as string;
      const position = start + i + 1;
      const entry = resultById.get(i);
      if (!entry) {
        report.failed += 1;
        logApiError(`Failed to delete product ${restId}`, new Error('Missing batch response entry'));
      } else if (!entry.errors) {
        report.deleted += 1;
        purgeable.push(offerId);
        console.log(`Deleted product ${restId} (${position}/${total})`);
      } else if (isNotFoundError(entry.errors)) {
        // Already absent from Merchant Center (e.g. the offerId generation
        // changed, or GMC expired it). The desired end state is reached; purge
        // the local record so it stops being flagged stale on every run.
        report.alreadyGone += 1;
        purgeable.push(offerId);
        console.log(
          `Product ${restId} already absent from Merchant Center; removed stale local record (${position}/${total})`,
        );
      } else {
        report.failed += 1;
        logApiError(`Failed to delete product ${restId}`, entry.errors);
      }
    }
    deleteVariantRecords(db, purgeable);
  }
  return report;
}

async function loadInlineCredentialsFromEnv(): Promise<JWTInput | undefined> {
  const raw = process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
  if (!raw) {
    return undefined;
  }

  const trimmed = raw.trim();
  if (!trimmed) {
    return undefined;
  }

  try {
    if (trimmed.startsWith('{')) {
      return JSON.parse(trimmed) as JWTInput;
    }
    const candidatePath = path.isAbsolute(trimmed)
      ? trimmed
      : path.resolve(process.cwd(), trimmed);
    const fileContent = await readFile(candidatePath, 'utf-8');
    return JSON.parse(fileContent) as JWTInput;
  } catch (error) {
    console.warn(
      'Unable to parse GOOGLE_SERVICE_ACCOUNT_JSON. Provide valid JSON or a path to the JSON file.',
      error instanceof Error ? error.message : error,
    );
    return undefined;
  }
}

const EXCLUDED_SIZE_TOKENS = new Set(['3XL', '4XL', '5XL', '6XL']);

function shouldExcludeSize(input: string): boolean {
  const trimmed = input.trim().toUpperCase();
  if (!trimmed) {
    return false;
  }
  return EXCLUDED_SIZE_TOKENS.has(trimmed);
}

function extractProductSizes(product: FeedProduct): {
  values: string[],
  hadInput: boolean,
  sourceMap: Map<string, FeedSize>,
} {
  const sizeEntries = toArray(product.sizes?.size as FeedSize | FeedSize[] | undefined);
  const normalizedSizes: string[] = [];
  const seen = new Set<string>();
  const sourceMap = new Map<string, FeedSize>();

  for (const entry of sizeEntries) {
    if (!entry) continue;
    const candidate = entry.value || entry.name || entry.size_label_1;
    if (!candidate) continue;
    const normalized = String(candidate).trim();
    if (!normalized || seen.has(normalized)) {
      continue;
    }
    if (shouldExcludeSize(normalized)) {
      continue;
    }
    seen.add(normalized);
    normalizedSizes.push(normalized);
    sourceMap.set(normalized.toLowerCase(), entry);
  }

  return {
    values: normalizedSizes,
    hadInput: sizeEntries.length > 0,
    sourceMap,
  };
}

function getFeedColorEntries(product: FeedProduct): FeedColor[] {
  return toArray(product.colors?.color as FeedColor | FeedColor[] | undefined);
}

function extractViewImageEntries(product: FeedProduct): FeedImage[] {
  const views = toArray(product.views?.view as FeedView | FeedView[] | undefined);
  if (!views.length) {
    return [];
  }
  const priorityNames = [
    'front',
    'back',
    'right sleeve',
    'right sleeve (short)',
    'right sleeve (long)',
    'left sleeve',
    'left sleeve (short)',
    'left sleeve (long)',
  ];
  const priorityMap = new Map<string, number>();
  priorityNames.forEach((name, index) => priorityMap.set(name, index));
  return views
    .map((view, index) => {
      const normalizedName = (view.name ?? '').toLowerCase();
      const priority = priorityMap.get(normalizedName) ?? (priorityNames.length + index);
      return {
        type: view.name ? `view:${view.name}` : 'view',
        src: view.image_url,
        order: priority,
      };
    })
    .filter((entry) => Boolean(entry.src))
    .sort((a, b) => a.order - b.order)
    .map(({ type, src }) => ({ type, src }));
}

function getImageCategory(entry: FeedImage): ImageCategory {
  const type = (entry.type ?? '').toLowerCase();
  if (type.includes('front')) {
    return 'front';
  }
  if (type.includes('back')) {
    return 'back';
  }
  return 'other';
}

function buildColorLabel(entry: FeedColor): string | undefined {
  const rawNames = [
    entry.name,
    ...toArray(entry.clr as FeedClr | FeedClr[] | undefined).map((clr) => clr?.name),
  ];
  const names = rawNames
    .map((name) => (name ? String(name).trim() : ''))
    .filter((name) => Boolean(name));
  if (!names.length) {
    const fallback = entry.color_id ?? entry.id;
    return fallback ? String(fallback) : undefined;
  }
  const uniqueNames = Array.from(new Set(names));
  const label = uniqueNames.join('/');
  return label.length <= COLOR_ATTRIBUTE_MAX_LENGTH ? label : label.slice(0, COLOR_ATTRIBUTE_MAX_LENGTH);
}

function getColorNameTokens(entry: FeedColor): string[] {
  return [
    entry.name,
    ...toArray(entry.clr as FeedClr | FeedClr[] | undefined).map((clr) => clr?.name),
  ]
    .map((name) => (name ? String(name).trim().toLowerCase() : ''))
    .filter(Boolean);
}

function getDefaultColorEntry(product: FeedProduct): FeedColor | undefined {
  const entries = getFeedColorEntries(product);
  if (!entries.length) {
    return undefined;
  }
  if (product.default_color_id) {
    const defaultId = String(product.default_color_id);
    const match = entries.find((entry) =>
      String(entry.id) === defaultId || String(entry.color_id) === defaultId,
    );
    if (match) {
      return match;
    }
  }
  return entries[0];
}

function resolveColorEntriesForLabel(
  label: string | undefined,
  product: FeedProduct,
  entries: FeedColor[],
): FeedColor[] {
  if (!entries.length) {
    return [];
  }
  if (!label) {
    const defaultEntry = getDefaultColorEntry(product);
    return defaultEntry ? [defaultEntry] : [entries[0]];
  }
  if (label === 'Multicolor') {
    return entries;
  }
  const tokens = label
    .split('/')
    .map((token) => token.trim().toLowerCase())
    .filter(Boolean);
  if (!tokens.length) {
    const defaultEntry = getDefaultColorEntry(product);
    return defaultEntry ? [defaultEntry] : [entries[0]];
  }
  const result: FeedColor[] = [];
  const used = new Set<FeedColor>();
  for (const token of tokens) {
    const match = entries.find((entry) => {
      if (used.has(entry)) return false;
      return getColorNameTokens(entry).some((name) =>
        name.includes(token) || token.includes(name),
      );
    });
    if (match) {
      used.add(match);
      result.push(match);
    }
  }
  if (!result.length) {
    const defaultEntry = getDefaultColorEntry(product);
    if (defaultEntry) {
      result.push(defaultEntry);
    }
  }
  return result.length ? result : [entries[0]];
}

interface ColorKeyword {
  value: string;
  label: string;
}

const NEUTRAL_COLOR_KEYWORDS: ColorKeyword[] = [
  { value: 'black', label: 'Black' },
  { value: 'white', label: 'White' },
  { value: 'grey', label: 'Grey' },
  { value: 'gray', label: 'Grey' },
];
const BLUE_COLOR_KEYWORDS: ColorKeyword[] = [
  { value: 'navy', label: 'Navy' },
  { value: 'blue', label: 'Blue' },
  { value: 'royal', label: 'Royal' },
];

function matchColorKeyword(
  normalizedValue: string,
  keywords: ColorKeyword[],
): string | undefined {
  for (const keyword of keywords) {
    if (normalizedValue === keyword.value) {
      return keyword.label;
    }
  }
  for (const keyword of keywords) {
    if (normalizedValue.includes(keyword.value)) {
      return keyword.label;
    }
  }
  return undefined;
}

function collectColorMatches(
  colors: string[],
  keywords: ColorKeyword[],
  limit = 3,
): Set<string> {
  const matches = new Set<string>();
  for (const keyword of keywords) {
    if (matches.size >= limit) break;

    let exactMatch: string | undefined;
    let fuzzyMatch: string | undefined;

    for (const raw of colors) {
      const normalized = raw.trim().toLowerCase();
      if (!normalized) continue;
      if (normalized === keyword.value) {
        exactMatch = keyword.label;
        break;
      }
      if (!fuzzyMatch && normalized.includes(keyword.value)) {
        fuzzyMatch = keyword.label;
      }
    }

    if (exactMatch) {
      matches.add(exactMatch);
    } else if (fuzzyMatch) {
      matches.add(fuzzyMatch);
    }
  }
  return matches;
}

function buildColorGroups(colors: string[]): string[] {
  if (!colors.length) return [];

  const neutralSet = collectColorMatches(colors, NEUTRAL_COLOR_KEYWORDS);
  const blueSet = collectColorMatches(colors, BLUE_COLOR_KEYWORDS);
  const normalizeColor = (value: string) => {
    const trimmed = value.trim().toLowerCase();
    return trimmed || undefined;
  };
  const totalColors = new Set<string>();
  const matchedColors = new Set<string>();
  for (const raw of colors) {
    const normalized = normalizeColor(raw);
    if (normalized) {
      totalColors.add(normalized);
    }
  }
  neutralSet.forEach((color) => {
    const normalized = normalizeColor(color);
    if (normalized) matchedColors.add(normalized);
  });
  blueSet.forEach((color) => {
    const normalized = normalizeColor(color);
    if (normalized) matchedColors.add(normalized);
  });
  const hasOther = totalColors.size > matchedColors.size;

  const groups: string[] = [];
  const totalPrimaryColors = neutralSet.size + blueSet.size;
  if (neutralSet.size && blueSet.size && totalPrimaryColors <= 3) {
    groups.push([...neutralSet, ...blueSet].join('/'));
  } else {
    if (neutralSet.size) {
      groups.push(Array.from(neutralSet).join('/'));
    }
    if (blueSet.size) {
      groups.push(Array.from(blueSet).join('/'));
    }
  }
  if (hasOther) {
    groups.push('Multicolor');
  }

  return groups;
}

const MAX_OFFER_ID_LENGTH = 50;

function buildVariantOfferId(baseOfferId: string, color?: string, size?: string): string {
  const normalize = (value: string) => value
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');

  const sizeSegment = size ? `-${size.toLowerCase()}` : '';
  const availableForColor = Math.max(
    MAX_OFFER_ID_LENGTH - baseOfferId.length - sizeSegment.length - 1,
    1,
  );

  let colorSlug = color ? normalize(color) : 'variant';
  if (colorSlug.length > availableForColor) {
    colorSlug = colorSlug.slice(0, availableForColor);
  }

  return `${baseOfferId}-${colorSlug}${sizeSegment}`;
}

function buildTokenSet(sources: Array<string | undefined>): Set<string> {
  const normalized = sources
    .map((part) => part?.toLowerCase() ?? '')
    .filter(Boolean)
    .join(' ')
    .replace(/['’]/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();

  if (!normalized) {
    return new Set();
  }

  return new Set(
    normalized
      .split(' ')
      .map((token) => token.trim())
      .filter(Boolean),
  );
}

const FEMALE_KEYWORDS = ['women', 'womens', 'woman', "woman's", 'lady', 'ladies', 'female', 'girl', 'girls', "girls'", "girl's"];
const MALE_KEYWORDS = ['men', 'mens', 'man', "man’s", 'male', 'boy', 'boys', "boys'", "boy's", 'guy', 'guys'];
const UNISEX_KEYWORDS = ['unisex'];
const AGE_KEYWORDS: Record<Exclude<AgeGroupValue, 'adult'>, string[]> = {
  newborn: ['newborn', 'new-born'],
  infant: ['infant', 'baby', 'layette'],
  toddler: ['toddler'],
  kids: ['youth', 'kid', 'kids', 'child', 'children', 'teen', 'junior', 'boys', 'girls'],
};

function inferGenderFromProduct(
  product: FeedProduct,
  productTypes: string[],
  options: InferenceOptions,
): GenderValue | undefined {
  const tokenSet = buildTokenSet([product.name, product.code, ...productTypes]);
  if (options.includeDescription) {
    const descriptionTokens = buildTokenSet([product.description ? he.decode(product.description) : undefined]);
    descriptionTokens.forEach((token) => tokenSet.add(token));
  }
  if (!tokenSet.size) return DEFAULT_GENDER;

  if (UNISEX_KEYWORDS.some((keyword) => tokenSet.has(keyword))) {
    return 'unisex';
  }

  const hasFemale = FEMALE_KEYWORDS.some((keyword) => tokenSet.has(keyword));
  const hasMale = MALE_KEYWORDS.some((keyword) => tokenSet.has(keyword));

  if (hasFemale && hasMale) return 'unisex';
  if (hasFemale) return 'female';
  if (hasMale) return 'male';
  return DEFAULT_GENDER;
}

function inferAgeGroupFromProduct(
  product: FeedProduct,
  productTypes: string[],
  options: InferenceOptions,
): AgeGroupValue | undefined {
  const tokenSet = buildTokenSet([product.name, product.code, ...productTypes]);
  if (options.includeDescription) {
    const descriptionTokens = buildTokenSet([product.description ? he.decode(product.description) : undefined]);
    descriptionTokens.forEach((token) => tokenSet.add(token));
  }
  if (!tokenSet.size) return DEFAULT_AGE_GROUP;

  if (AGE_KEYWORDS.newborn.some((keyword) => tokenSet.has(keyword))) return 'newborn';
  if (AGE_KEYWORDS.infant.some((keyword) => tokenSet.has(keyword))) return 'infant';
  if (AGE_KEYWORDS.toddler.some((keyword) => tokenSet.has(keyword))) return 'toddler';
  if (AGE_KEYWORDS.kids.some((keyword) => tokenSet.has(keyword))) return 'kids';
  if (tokenSet.has('adult')) return 'adult';
  return DEFAULT_AGE_GROUP;
}

function extractProductCategories(
  product: FeedProduct,
  categoryMap: Record<string, string>,
): string[] {
  const categoryEntries = toArray(
    product.categories?.category as FeedProductCategory | FeedProductCategory[] | undefined,
  );
  const values: string[] = [];
  const seen = new Set<string>();

  for (const entry of categoryEntries) {
    if (!entry) continue;
    const id = entry.category_id || entry.id;
    if (!id || seen.has(id)) continue;
    seen.add(id);
    const mapped = categoryMap[id];
    values.push(mapped || id);
  }

  return values;
}

function getDefaultColorId(product: FeedProduct): string | undefined {
  if (product.default_color_id) {
    return String(product.default_color_id);
  }
  const colors = toArray(product.colors?.color as FeedColor | FeedColor[] | undefined);
  return colors[0]?.id || colors[0]?.color_id;
}

function getDefaultSize(product: FeedProduct): FeedSize | undefined {
  const sizes = toArray(product.sizes?.size as FeedSize | FeedSize[] | undefined);
  if (!sizes.length) return undefined;
  const selected = sizes.find((size) =>
    typeof size.selected === 'string' && size.selected.toLowerCase() === 'true',
  );
  return selected || sizes[0];
}

function getPreferredImageSizeEntry(): FeedSize {
  return { id: PREFERRED_IMAGE_SIZE_ID };
}

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function replacePlaceholder(
  input: string,
  placeholder: string,
  value?: string,
): string {
  if (!input || !value) return input;
  const rawRegex = new RegExp(`\\[${placeholder}\\]`, 'gi');
  const encodedPlaceholder = encodeURIComponent(`[${placeholder}]`);
  const encodedRegex = new RegExp(escapeRegex(encodedPlaceholder), 'gi');
  return input
    .replace(rawRegex, value)
    .replace(encodedRegex, encodeURIComponent(value));
}

function materializeImageSource(
  src: string | undefined,
  product: FeedProduct,
  color?: FeedColor,
  size?: FeedSize,
): string | undefined {
  if (!src) return undefined;
  const defaultColorId = getDefaultColorId(product);
  const defaultSize = getDefaultSize(product);
  const colorId = color?.color_id || color?.id || defaultColorId;
  const sizeEntry = size ?? defaultSize;
  let result = src;

  if (colorId) {
    result = replacePlaceholder(result, 'COLOR_ID', String(colorId));
  }
  if (sizeEntry?.id) {
    result = replacePlaceholder(result, 'SIZE_ID', String(sizeEntry.id));
  }
  const sizeToken = sizeEntry?.id || sizeEntry?.value || sizeEntry?.name || sizeEntry?.size_label_1;
  if (sizeToken) {
    result = replacePlaceholder(result, 'SIZE', sizeToken);
  }

  return result;
}

function buildVariantImageLinks(
  imageEntries: FeedImage[],
  product: FeedProduct,
  colorEntries: FeedColor[],
  sizeEntry: FeedSize | undefined,
  assetBaseUrl: string,
): string[] {
  const urls: string[] = [];
  const seen = new Set<string>();
  const colorsToApply = colorEntries.length ? colorEntries : [undefined];
  const preferredImageSize = getPreferredImageSizeEntry();
  const effectiveSizeEntry = preferredImageSize ?? sizeEntry;

  const tryAddImage = (entry: FeedImage, colorEntry: FeedColor | undefined) => {
    const materialized = materializeImageSource(entry?.src, product, colorEntry, effectiveSizeEntry);
    const absolute = ensureAbsoluteUrl(assetBaseUrl, materialized);
    if (absolute && !seen.has(absolute)) {
      seen.add(absolute);
      urls.push(absolute);
      return true;
    }
    return false;
  };

  const addImagesForCategory = (
    category: ImageCategory,
    predicate: (entry: FeedImage) => boolean,
  ) => {
    for (const entry of imageEntries) {
      if (!predicate(entry)) continue;
      for (const colorEntry of colorsToApply) {
        if (tryAddImage(entry, colorEntry) && urls.length >= MAX_VARIANT_IMAGE_COUNT) {
          return;
        }
      }
      if (urls.length >= MAX_VARIANT_IMAGE_COUNT) {
        return;
      }
    }
  };

  const imagesByCategory = {
    'front': (entry: FeedImage) => getImageCategory(entry) === 'front',
    'back': (entry: FeedImage) => getImageCategory(entry) === 'back',
    'other': (entry: FeedImage) => getImageCategory(entry) === 'other',
  } as const;

  addImagesForCategory('front', imagesByCategory.front);
  if (urls.length < MAX_VARIANT_IMAGE_COUNT) {
    addImagesForCategory('back', imagesByCategory.back);
  }
  if (urls.length < MAX_VARIANT_IMAGE_COUNT) {
    addImagesForCategory('other', imagesByCategory.other);
  }

  if (urls.length < MAX_VARIANT_IMAGE_COUNT) {
    for (const entry of imageEntries) {
      for (const colorEntry of colorsToApply) {
        if (tryAddImage(entry, colorEntry) && urls.length >= MAX_VARIANT_IMAGE_COUNT) {
          return urls;
        }
      }
      if (urls.length >= MAX_VARIANT_IMAGE_COUNT) {
        break;
      }
    }
  }

  return urls;
}

function mapFeedProductToGoogleProduct(
  product: FeedProduct,
  options: MappingOptions,
  categoryMap: Record<string, string>,
  manufacturerMap: Record<string, string>,
  inferenceOptions: InferenceOptions,
): SchemaProduct[] {
  const priceValue = Number(product.price ?? product.cheapest_price ?? 0);
  const templatePath = applyTemplate(options.productPathTemplate, product);
  const productLink = ensureAbsoluteUrl(options.baseStoreUrl, templatePath) ?? options.baseStoreUrl;

  const baseImageEntries = toArray(product.images?.image as FeedImage | FeedImage[] | undefined);
  const viewImageEntries = extractViewImageEntries(product);
  const imageEntries = [...viewImageEntries, ...baseImageEntries];
  const defaultImageLinks = buildVariantImageLinks(
    imageEntries,
    product,
    [],
    undefined,
    options.assetBaseUrl,
  );
  const [fallbackPrimaryImage, ...fallbackAdditionalImages] = defaultImageLinks;

  const sanitizedDescription = sanitizeDescription(product.description || String(product.name || ''));
  const productIdPart = product.id ? String(product.id) : undefined;
  const codePart = product.code ? String(product.code) : undefined;
  const baseOfferId = codePart && productIdPart
    ? `${codePart}-${productIdPart}`
    : (productIdPart ?? codePart ?? slugify(product.name)) ?? `product-${Date.now()}`;
  const itemGroupId = codePart && productIdPart
    ? `${codePart}-${productIdPart}`
    : (codePart ?? productIdPart);
  const {
    values: sizes,
    hadInput: hadSizeEntries,
    sourceMap: sizeSourceMap,
  } = extractProductSizes(product);
  if (hadSizeEntries && !sizes.length) {
    return [];
  }
  const feedColorEntries = getFeedColorEntries(product);
  const productTypes = extractProductCategories(product, categoryMap);
  const sizeValues = sizes.length ? sizes : [undefined];
  let colorVariants: Array<{ label: string | undefined, entries: FeedColor[] }>;
  if (!feedColorEntries.length) {
    colorVariants = [{ label: undefined, entries: [] }];
  } else if (feedColorEntries.length <= 5) {
    colorVariants = feedColorEntries.map((entry) => ({
      label: buildColorLabel(entry),
      entries: [entry],
    }));
  } else {
    const groupLabels = buildColorGroups(feedColorEntries.map((entry) => buildColorLabel(entry) ?? 'Multicolor'));
    colorVariants = groupLabels.map((label) => ({
      label,
      entries: resolveColorEntriesForLabel(label, product, feedColorEntries),
    }));
  }
  const genderInference = inferGenderFromProduct(product, productTypes, inferenceOptions) ?? DEFAULT_GENDER;
  const ageGroup = inferAgeGroupFromProduct(product, productTypes, inferenceOptions) ?? DEFAULT_AGE_GROUP;
  const gender = ageGroup === 'kids' ? DEFAULT_KIDS_GENDER : genderInference;
  const manufacturerName = product.manufacturer_id
    ? manufacturerMap[String(product.manufacturer_id)] ?? String(product.manufacturer_id)
    : undefined;
  const baseTitle = buildTitleWithBrand(product.name?.trim() || baseOfferId, manufacturerName);

  const baseProduct = {
    itemGroupId: itemGroupId ?? baseOfferId,
    title: baseTitle,
    description: sanitizedDescription,
    link: productLink,
    contentLanguage: options.contentLanguage,
    targetCountry: options.targetCountry,
    channel: options.channel,
    availability: options.defaultAvailability,
    condition: options.defaultCondition,
    price: priceValue
      ? {
          currency: options.priceCurrency,
          value: priceValue.toFixed(2),
        }
      : undefined,
    brand: manufacturerName,
    mpn: product.code,
    googleProductCategory: options.defaultGpc,
    customLabel0: product.type_id ? String(product.type_id) : undefined,
    gender,
    ageGroup,
    productTypes: productTypes.length ? productTypes : undefined,
  };

  const variants: SchemaProduct[] = [];
  for (const { label: colorValue, entries: colorEntries } of colorVariants) {
    for (const sizeValue of sizeValues) {
      const sizeEntry = sizeValue ? sizeSourceMap.get(sizeValue.toLowerCase()) : undefined;
      const imageColorEntries = (colorValue ?? '').trim().toLowerCase() === 'multicolor'
        ? getMulticolorTitleEntries(colorEntries)
        : colorEntries;
      const variantImageLinks = buildVariantImageLinks(
        imageEntries,
        product,
        imageColorEntries,
        sizeEntry,
        options.assetBaseUrl,
      );
      const [variantPrimaryImage, ...variantAdditionalImages] = variantImageLinks.length
        ? variantImageLinks
        : defaultImageLinks;
      const titleImageLinks = [variantPrimaryImage, ...variantAdditionalImages].filter(
        (value): value is string => Boolean(value),
      );

      const variant: SchemaProduct = {
        ...baseProduct,
        offerId: buildVariantOfferId(baseOfferId, colorValue, sizeValue),
        itemGroupId: baseProduct.itemGroupId ?? baseOfferId,
        title: buildTitleWithColor(
          baseTitle,
          colorValue,
          imageColorEntries,
          variantPrimaryImage ?? fallbackPrimaryImage,
          titleImageLinks,
        ),
        color: colorValue,
        sizes: sizeValue ? [sizeValue] : undefined,
        imageLink: variantPrimaryImage ?? fallbackPrimaryImage,
        additionalImageLinks: variantAdditionalImages.length
          ? variantAdditionalImages
          : (fallbackAdditionalImages.length ? fallbackAdditionalImages : undefined),
      };
      variant.gender = gender;
      variant.ageGroup = ageGroup;
      variants.push(variant);
    }
  }

  return variants.length ? variants : [{ ...baseProduct, offerId: baseOfferId }];
}

async function createContentClient() {
  const credentialsPath = process.env.GOOGLE_APPLICATION_CREDENTIALS;
  const inlineCredentials = await loadInlineCredentialsFromEnv();

  const googleAuth = new google.auth.GoogleAuth({
    keyFile: credentialsPath,
    credentials: inlineCredentials,
    scopes: ['https://www.googleapis.com/auth/content'],
  });

  return google.content({ version: 'v2.1', auth: googleAuth });
}

function describeVariant(product: SchemaProduct): { displayTitle: string; variantLabel: string } {
  const displayTitle = (product.title ?? 'n/a').replace(/\s+/g, ' ').trim() || 'n/a';
  const displayColor = product.color ?? 'n/a';
  const displaySize = product.sizes?.[0] ?? 'n/a';
  const variantLabel = `title: ${displayTitle}, color: ${displayColor}, size: ${displaySize}, gender: ${product.gender ?? 'n/a'}, ageGroup: ${product.ageGroup ?? 'n/a'}`;
  return { displayTitle, variantLabel };
}

async function uploadProducts(
  items: UploadQueueItem[],
  merchantId: string,
  contentApi: content_v2_1.Content,
  db: SqliteDatabase,
  dryRun: boolean,
  batchSize: number,
): Promise<UploadReport> {
  const report: UploadReport = { planned: items.length, success: 0, failed: 0 };
  if (!items.length) {
    console.log('No product updates detected.');
    return report;
  }

  const total = items.length;

  for (let start = 0; start < total; start += batchSize) {
    if (isStopRequested()) {
      console.log('Stop requested. Halting product upload loop.');
      break;
    }
    const chunk = items.slice(start, start + batchSize);

    // Build the batch, skipping malformed items and short-circuiting dry runs.
    const entries: content_v2_1.Schema$ProductsCustomBatchRequestEntry[] = [];
    const entryItems: UploadQueueItem[] = [];
    for (const item of chunk) {
      const { product } = item;
      if (!product.offerId) {
        console.warn('Skipping product with missing offerId.');
        report.failed += 1;
        continue;
      }
      if (dryRun) {
        const { variantLabel } = describeVariant(product);
        console.log(`[dry-run] Would upload product ${product.offerId} (${variantLabel})`);
        report.success += 1;
        continue;
      }
      entries.push({
        batchId: entryItems.length,
        merchantId,
        method: 'insert',
        product,
      });
      entryItems.push(item);
    }

    if (!entries.length) {
      continue;
    }

    const results = await runProductsCustomBatch(
      contentApi,
      entries,
      `upload batch ${start + 1}-${start + chunk.length} of ${total}`,
    );
    if (results === null) {
      // Whole request failed (non-retryable) or a stop was requested. Count the
      // batch as failed; nothing is recorded locally so the next run retries.
      report.failed += entryItems.length;
      continue;
    }

    const resultById = indexBatchResults(results);
    const successfulRecords: CachedVariantRecord[] = [];
    for (let i = 0; i < entryItems.length; i += 1) {
      const { product, hash } = entryItems[i];
      const { displayTitle, variantLabel } = describeVariant(product);
      const entry = resultById.get(i);
      if (!entry) {
        logApiError(`Failed to upload product ${product.offerId} (${displayTitle})`, new Error('Missing batch response entry'));
        report.failed += 1;
      } else if (entry.errors) {
        logApiError(`Failed to upload product ${product.offerId} (${displayTitle})`, entry.errors);
        report.failed += 1;
      } else {
        report.success += 1;
        console.log(`Uploaded product ${product.offerId} (${variantLabel})`);
        successfulRecords.push({
          offerId: product.offerId as string,
          itemGroupId: product.itemGroupId ?? undefined,
          hash,
          updatedAt: Date.now(),
        });
      }
    }
    upsertVariantRecords(db, successfulRecords);
  }

  console.log(
    `Upload finished. Success: ${report.success}, Failed: ${report.failed}`,
  );
  return report;
}

// Prints a compact, always-last summary so the planned/actual counts survive
// the flood of per-product log lines.
function printRunSummary(
  upload: UploadReport | undefined,
  del: DeleteReport | undefined,
  deletesSkipped: boolean,
  dryRun: boolean,
): void {
  const rule = '='.repeat(52);
  const lines: string[] = [];
  lines.push(rule);
  lines.push(dryRun ? 'RUN SUMMARY (dry-run - no changes were made)' : 'RUN SUMMARY');
  lines.push(rule);

  if (!upload || upload.planned === 0) {
    lines.push('Uploads:  none needed (feed already in sync)');
  } else if (dryRun) {
    lines.push(`Uploads:  ${upload.planned} would be created/updated`);
  } else {
    lines.push(`Uploads:  ${upload.planned} planned  ->  ${upload.success} succeeded, ${upload.failed} failed`);
  }

  if (deletesSkipped) {
    lines.push('Deletes:  skipped (partial run via --limit)');
  } else if (!del || del.planned === 0) {
    lines.push('Deletes:  none needed');
  } else if (dryRun) {
    lines.push(`Deletes:  ${del.planned} would be deleted`);
  } else {
    lines.push(`Deletes:  ${del.planned} planned  ->  ${del.deleted} deleted, ${del.alreadyGone} already-gone, ${del.failed} failed`);
  }
  lines.push(rule);

  console.log(`\n${lines.join('\n')}`);
}

async function main() {
  const startTime = Date.now();
  const formatTimestamp = (timestamp: number) =>
    new Date(timestamp).toLocaleString('en-US', { timeZone: 'America/New_York' });
  console.log(`[run] Started at ${formatTimestamp(startTime)} (EST)`);

  let db: SqliteDatabase | null = null;
  let uploadReport: UploadReport | undefined;
  let deleteReport: DeleteReport | undefined;
  let deletesSkipped = false;
  let dryRun = false;
  let aborted = false;
  try {
    const cliOptions = parseCliArgs(process.argv.slice(2));
    dryRun = cliOptions.dryRun;
    const merchantId = getEnvVar('GOOGLE_MERCHANT_ID');
    const storeBaseUrl = getEnvVar('STORE_BASE_URL', 'https://l1print.com/');

    const { categories: categoryMap, manufacturers: manufacturerMap } = await loadMetaDataMaps(cliOptions.metaPath);
    if (Object.keys(categoryMap).length) {
      console.log(`Loaded ${Object.keys(categoryMap).length} categories from ${cliOptions.metaPath}`);
    } else {
      console.warn(`No categories parsed from ${cliOptions.metaPath}. Product types will use raw IDs.`);
    }
    if (!Object.keys(manufacturerMap).length) {
      console.warn(`No manufacturers parsed from ${cliOptions.metaPath}. Brand names will use raw IDs.`);
    }

    const mappingOptions: MappingOptions = {
      baseStoreUrl: storeBaseUrl,
      assetBaseUrl: process.env.STORE_ASSET_BASE_URL ?? storeBaseUrl,
      productPathTemplate: process.env.PRODUCT_PATH_TEMPLATE ?? '/blank_product/{id}/{nameSlug}',
      contentLanguage: process.env.GOOGLE_CONTENT_LANGUAGE ?? 'en',
      targetCountry: process.env.GOOGLE_TARGET_COUNTRY ?? 'US',
      channel: (process.env.GOOGLE_CHANNEL ?? 'online') as 'online' | 'local',
      priceCurrency: process.env.GOOGLE_PRICE_CURRENCY ?? 'USD',
      defaultAvailability: process.env.GOOGLE_DEFAULT_AVAILABILITY ?? 'in stock',
      defaultCondition: process.env.GOOGLE_PRODUCT_CONDITION ?? 'new',
      defaultGpc: process.env.GOOGLE_DEFAULT_PRODUCT_CATEGORY,
    };

    console.log(`Loading feed from: ${cliOptions.xmlPath}`);
    const feedProducts = await loadFeedProducts(cliOptions.xmlPath);
    if (!feedProducts.length) {
      console.warn('No products found in the feed. Proceeding to check for stale products to delete.');
    }

    const selectedProducts = typeof cliOptions.limit === 'number'
      ? feedProducts.slice(0, cliOptions.limit)
      : feedProducts;

    const inferenceOptions: InferenceOptions = {
      includeDescription: cliOptions.includeDescriptionInInference,
    };

    const googleProducts = selectedProducts.flatMap((item) =>
      mapFeedProductToGoogleProduct(item, mappingOptions, categoryMap, manufacturerMap, inferenceOptions),
    );
    console.log(`Prepared ${googleProducts.length} variant products for evaluation.`);

    db = await getDatabase();
    const cachedVariants = loadCachedVariants(db);
    const seenOfferIds = new Set<string>();
    const duplicateOfferIds = new Set<string>();
    const uploadQueue: UploadQueueItem[] = [];

    for (const product of googleProducts) {
      if (!product.offerId) continue;
      if (seenOfferIds.has(product.offerId)) {
        if (!duplicateOfferIds.has(product.offerId)) {
          duplicateOfferIds.add(product.offerId);
          logDuplicateOfferId(product);
        }
      } else {
        seenOfferIds.add(product.offerId);
      }
      const hash = hashProduct(product);
      const cached = cachedVariants.get(product.offerId);
      if (!shouldReuploadVariant(cached, hash, cliOptions.refreshMaxAgeMs, Date.now())) {
        continue;
      }
      uploadQueue.push({ product, hash });
    }

    // Stale deletion is a garbage-collection step: it removes cached products
    // that are absent from the desired state (the feed). That is only safe when
    // we evaluated the COMPLETE feed. With a partial `--limit`, seenOfferIds only
    // covers the slice, so every product beyond the limit would be wrongly
    // flagged stale and deleted from Merchant Center. Skip deletion in that case.
    const isPartialFeed = selectedProducts.length < feedProducts.length;
    deletesSkipped = isPartialFeed;
    const staleOfferIds = isPartialFeed
      ? []
      : Array.from(cachedVariants.keys()).filter((offerId) => !seenOfferIds.has(offerId));

    if (!uploadQueue.length) {
      console.log('No new or updated products detected in the current feed.');
    } else {
      console.log(`Detected ${uploadQueue.length} products that need to be created or updated.`);
    }
    if (isPartialFeed) {
      console.warn(
        colorizeRed(
          `[skip-delete] Processed ${selectedProducts.length}/${feedProducts.length} feed products (partial run via --limit). ` +
            'Skipping stale-product deletion to avoid removing valid products that were not evaluated.',
        ),
      );
    } else if (staleOfferIds.length) {
      console.log(`Detected ${staleOfferIds.length} products that need to be deleted.`);
    }

    const contentApi = await createContentClient();

    console.log(
      `Using custombatch with batch size ${cliOptions.batchSize}; refreshing unchanged products older than ${Math.round(cliOptions.refreshMaxAgeMs / MS_PER_DAY)} days.`,
    );

    // Give the operator a window to read the plan and abort before anything is
    // written to Merchant Center. Skipped for dry-runs, no-op runs, and when the
    // delay is 0 (e.g. --yes / cron).
    const hasWork = uploadQueue.length > 0 || staleOfferIds.length > 0;
    if (!cliOptions.dryRun && hasWork && cliOptions.confirmDelayMs > 0) {
      console.log(
        `About to change Merchant Center: ${uploadQueue.length} to upload, ${staleOfferIds.length} to delete.`,
      );
      const proceed = await waitBeforeMutating(cliOptions.confirmDelayMs);
      if (!proceed) {
        aborted = true;
        console.log(
          colorizeRed(
            `Aborted before any changes. (planned: ${uploadQueue.length} upload, ${staleOfferIds.length} delete)`,
          ),
        );
      }
    }

    if (!aborted) {
      if (staleOfferIds.length) {
        deleteReport = await deleteStaleProducts(staleOfferIds, merchantId, mappingOptions, contentApi, db, cliOptions.dryRun, cliOptions.batchSize);
      }

      uploadReport = await uploadProducts(uploadQueue, merchantId, contentApi, db, cliOptions.dryRun, cliOptions.batchSize);
    }
  } finally {
    if (db) {
      db.close();
      dbInstance = null;
    }
  }

  if (!aborted) {
    printRunSummary(uploadReport, deleteReport, deletesSkipped, dryRun);
  }

  const endTime = Date.now();
  const durationSeconds = ((endTime - startTime) / 1000).toFixed(2);
  console.log(`[run] Finished at ${formatTimestamp(endTime)} (EST, duration: ${durationSeconds}s)`);
  const exitCode = stopRequested ? 130 : 0;
  process.exit(exitCode);
}

// Only run the sync when executed directly (e.g. `tsx upload_to_gmc.ts`), not
// when imported by unit tests.
const isMainModule = Boolean(process.argv[1]) && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMainModule) {
  main().catch((error) => {
    console.error('Fatal error while syncing Google Merchant Center products:', error);
    process.exit(1);
  });
}

export {
  isNotFoundError,
  isNetworkError,
  parseBatchSize,
  parseRefreshDays,
  parseConfirmDelaySeconds,
  shouldReuploadVariant,
  parseLimit,
  createRestProductId,
  indexBatchResults,
  buildVariantOfferId,
  hashProduct,
  upsertVariantRecord,
  upsertVariantRecords,
  deleteVariantRecords,
  loadCachedVariants,
  runProductsCustomBatch,
  uploadProducts,
  deleteStaleProducts,
  // pure helpers / pipeline
  ensureAbsoluteUrl,
  slugify,
  applyTemplate,
  sanitizeDescription,
  buildTitleWithBrand,
  buildTitleWithColor,
  toArray,
  shouldExcludeSize,
  getEnvVar,
  resolvePath,
  parseCliArgs,
  getRetryDelayMs,
  withTimeout,
  describeVariant,
  printRunSummary,
  logApiError,
  logDuplicateOfferId,
  loadFeedProducts,
  loadMetaDataMaps,
  loadInlineCredentialsFromEnv,
  mapFeedProductToGoogleProduct,
};
export type {
  MappingOptions,
  CachedVariantRecord,
  UploadQueueItem,
  SqliteDatabase,
  InferenceOptions,
  FeedProduct,
  CliOptions,
  UploadReport,
  DeleteReport,
};
function logApiError(context: string, error: unknown) {
  if (error && typeof error === 'object' && 'errors' in (error as Record<string, unknown>)) {
    const errObj = error as {
      errors?: Array<{ reason?: string; message?: string; domain?: string }>;
      message?: string;
    };
    const primary = errObj.errors && errObj.errors[0];
    const reason = primary?.reason ?? 'unknown_reason';
    const message = primary?.message ?? errObj.message ?? String(error);
    console.error(colorizeRed(`[error] ${context} | reason=${reason} | message=${message}`));
  } else {
    const message = error instanceof Error ? error.message : String(error);
    console.error(colorizeRed(`[error] ${context} | message=${message}`));
  }
}

function logDuplicateOfferId(product: SchemaProduct) {
  const color = product.color ?? 'n/a';
  const size = product.sizes?.[0] ?? 'n/a';
  const title = product.title ?? 'n/a';
  const itemGroupId = product.itemGroupId ?? 'n/a';
  console.error(
    colorizeRed(
      `[dup] offerId=${product.offerId} | itemGroupId=${itemGroupId} | color=${color} | size=${size} | title=${title}`,
    ),
  );
}

function isNotFoundError(error: unknown): boolean {
  if (error && typeof error === 'object') {
    const errObj = error as {
      errors?: Array<{ reason?: string }>;
      code?: unknown;
      status?: unknown;
    };
    if (errObj.errors?.some((entry) => entry?.reason === 'notFound')) {
      return true;
    }
    if (errObj.code === 404 || errObj.code === '404' || errObj.status === 404) {
      return true;
    }
  }
  return false;
}

const NETWORK_ERROR_CODES = new Set(['ENOTFOUND', 'EAI_AGAIN', 'ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT']);

function isNetworkError(error: unknown): boolean {
  if (!error || typeof error !== 'object') {
    return false;
  }
  const candidate = error as Record<string, unknown>;
  const code = candidate.code ? String(candidate.code) : '';
  if (NETWORK_ERROR_CODES.has(code)) {
    return true;
  }
  const message = candidate.message ? String(candidate.message).toLowerCase() : '';
  return Boolean(message && (
    message.includes('getaddrinfo') ||
    message.includes('socket hang up') ||
    message.includes('network') ||
    message.includes('fetch failed')
  ));
}
