import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { google } from 'googleapis';
import { parseStringPromise } from 'xml2js';
import dotenv from 'dotenv';
import type { JWTInput } from 'google-auth-library';
import {
  createMerchantClient,
  deleteProductInput,
  isNotFoundError,
  isForeignDataSourceError,
  type MerchantContext,
} from './merchant.js';

interface DeleteCliOptions {
  xmlPath: string;
  dryRun: boolean;
}

interface FeedProduct {
  id?: string;
  code?: string;
}

const DEFAULT_FEED_LABEL = 'US';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

initializeEnv();

function initializeEnv() {
  const lookupPaths = [
    path.resolve(process.cwd(), '.env'),
    path.resolve(__dirname, '.env'),
    path.resolve(__dirname, '..', '.env'),
  ];

  for (const envPath of lookupPaths) {
    const result = dotenv.config({ path: envPath });
    if (!result.error) {
      break;
    }
  }
}

function parseCliArgs(args: string[]): DeleteCliOptions {
  let xmlPath = path.resolve(__dirname, 'data_feeds', 'products-delete.xml');
  let dryRun = false;

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === '--file' && args[i + 1]) {
      xmlPath = resolvePath(args[i + 1]);
      i += 1;
    } else if (arg.startsWith('--file=')) {
      const [, value] = arg.split('=');
      xmlPath = resolvePath(value);
    } else if (arg === '--dry-run') {
      dryRun = true;
    }
  }

  return { xmlPath, dryRun };
}

function resolvePath(inputPath?: string): string {
  if (!inputPath) {
    return path.resolve(__dirname, 'data_feeds', 'products-delete.xml');
  }
  return path.isAbsolute(inputPath)
    ? inputPath
    : path.resolve(process.cwd(), inputPath);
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

async function loadDeleteList(xmlPath: string): Promise<string[]> {
  const content = await readFile(xmlPath, 'utf-8');
  const parsed = await parseStringPromise(content, {
    explicitArray: false,
    mergeAttrs: true,
    trim: true,
  });

  const feedProducts = parsed?.products?.product;
  if (!feedProducts) {
    return [];
  }

  const entries: FeedProduct[] = Array.isArray(feedProducts) ? feedProducts : [feedProducts];
  const offerIds = entries
    .map((item) => item.code || item.id)
    .filter((value): value is string => Boolean(value));
  return Array.from(new Set(offerIds));
}

async function createMerchantContext(merchantId: string, feedLabel: string): Promise<MerchantContext> {
  const auth = new google.auth.GoogleAuth({
    keyFile: process.env.GOOGLE_APPLICATION_CREDENTIALS,
    credentials: await loadInlineCredentialsFromEnv(),
    scopes: ['https://www.googleapis.com/auth/content'],
  });
  return {
    products: createMerchantClient(auth),
    account: `accounts/${merchantId}`,
    // Manual tool: delete from an explicit data source. Unlike the sync we do
    // NOT auto-create one -- deleting from a source we just made is pointless.
    dataSource: getEnvVar('GMC_DATA_SOURCE'),
    feedLabel,
  };
}

async function deleteProducts(
  offerIds: string[],
  ctx: MerchantContext | undefined,
  contentLanguage: string,
) {
  if (!offerIds.length) {
    console.log('No offer IDs found in the delete file.');
    return;
  }

  const tally = { deleted: 0, alreadyGone: 0, foreignSource: 0, failed: 0 };
  for (let index = 0; index < offerIds.length; index += 1) {
    const offerId = offerIds[index];
    const position = `(${index + 1}/${offerIds.length})`;
    if (!ctx) {
      console.log(`[dry-run] ${position} Would delete product ${offerId}`);
      continue;
    }
    try {
      await deleteProductInput(ctx, contentLanguage, offerId);
      tally.deleted += 1;
      console.log(`Deleted product ${offerId} ${position}`);
    } catch (error) {
      if (isNotFoundError(error)) {
        tally.alreadyGone += 1;
        console.log(`Product ${offerId} already absent from Merchant Center ${position}`);
      } else if (isForeignDataSourceError(error)) {
        tally.foreignSource += 1;
        console.log(`Product ${offerId} belongs to another data source; cannot delete from ${ctx.dataSource} ${position}`);
      } else {
        tally.failed += 1;
        console.error(`Failed to delete product ${offerId} ${position}:`, error);
      }
    }
  }

  if (ctx) {
    console.log(
      `Delete finished: ${tally.deleted} deleted, ${tally.alreadyGone} already-gone, ` +
        `${tally.foreignSource} in other source, ${tally.failed} failed.`,
    );
  }
}

async function main() {
  const cliOptions = parseCliArgs(process.argv.slice(2));
  const merchantId = getEnvVar('GOOGLE_MERCHANT_ID');
  const feedLabel = getEnvVar('GMC_FEED_LABEL', DEFAULT_FEED_LABEL);
  const contentLanguage = process.env.GOOGLE_CONTENT_LANGUAGE ?? 'en';

  console.log(`Loading delete list from ${cliOptions.xmlPath}`);
  const offerIds = await loadDeleteList(cliOptions.xmlPath);
  console.log(`Found ${offerIds.length} offer IDs slated for deletion.`);

  const ctx = cliOptions.dryRun
    ? undefined
    : await createMerchantContext(merchantId, feedLabel);
  await deleteProducts(offerIds, ctx, contentLanguage);
}

main().catch((error) => {
  console.error('Fatal error while deleting Google Merchant Center products:', error);
  process.exit(1);
});
