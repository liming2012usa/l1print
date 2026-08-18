// Merchant API (products_v1) layer. Replaces the discontinued Content API for
// Shopping v2.1. Keeps everything the rest of the sync needs behind a small,
// testable surface: build a client, ensure an API data source exists, translate
// our internal flat product into a ProductInput, encode resource names, and run
// requests through a concurrency pool (Merchant API removed custombatch).
import { google, content_v2_1, merchantapi_products_v1, merchantapi_datasources_v1 } from 'googleapis';

// Use googleapis' own bundled GoogleAuth type so it matches what the API
// factories expect (the top-level google-auth-library is a different instance).
type GoogleAuth = InstanceType<typeof google.auth.GoogleAuth>;

type SchemaProduct = content_v2_1.Schema$Product;
type ProductInput = merchantapi_products_v1.Schema$ProductInput;
type ProductAttributes = merchantapi_products_v1.Schema$ProductAttributes;

export interface MerchantContext {
  products: merchantapi_products_v1.Merchantapi;
  account: string; // e.g. accounts/123456
  dataSource: string; // e.g. accounts/123456/dataSources/104628
  feedLabel: string; // e.g. US
}

// Content API used { value: "24.99", currency: "USD" }; Merchant API uses micros
// (1 unit = 1_000_000 micros).
export function priceToMicros(value?: string | null): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return undefined;
  return Math.round(parsed * 1_000_000).toString();
}

// Translates our internal flat product (still produced by the existing mapping
// pipeline) into a Merchant API ProductInput. Attributes move under
// productAttributes; targetCountry/channel are dropped in favor of feedLabel.
// Content API accepted human strings ("in stock", "new", "male", "adult") for
// several attributes that are strict enums in Merchant API. Convert to the
// enum form: uppercase with spaces as underscores ("in stock" -> "IN_STOCK").
export function toEnumValue(value?: string | null): string | undefined {
  const trimmed = value?.trim();
  if (!trimmed) return undefined;
  return trimmed.toUpperCase().replace(/\s+/g, '_');
}

export function toProductInput(product: SchemaProduct, feedLabel: string): ProductInput {
  const attributes: ProductAttributes = {
    title: product.title ?? undefined,
    description: product.description ?? undefined,
    link: product.link ?? undefined,
    imageLink: product.imageLink ?? undefined,
    additionalImageLinks: product.additionalImageLinks ?? undefined,
    availability: toEnumValue(product.availability),
    condition: toEnumValue(product.condition),
    brand: product.brand ?? undefined,
    mpn: product.mpn ?? undefined,
    googleProductCategory: product.googleProductCategory ?? undefined,
    productTypes: product.productTypes ?? undefined,
    color: product.color ?? undefined,
    // Merchant API takes a single `size`; our internal product carries one-element sizes[].
    size: product.sizes?.[0] ?? undefined,
    gender: toEnumValue(product.gender),
    ageGroup: toEnumValue(product.ageGroup),
    itemGroupId: product.itemGroupId ?? undefined,
    customLabel0: product.customLabel0 ?? undefined,
    price: product.price
      ? { amountMicros: priceToMicros(product.price.value), currencyCode: product.price.currency ?? undefined }
      : undefined,
  };
  return {
    offerId: product.offerId ?? undefined,
    contentLanguage: product.contentLanguage ?? undefined,
    feedLabel,
    productAttributes: attributes,
  };
}

// Merchant API identifies a product input by contentLanguage~feedLabel~offerId,
// unpadded-base64url-encoded. We always encode because our offerIds can contain
// spaces (e.g. "...-one size") which are not safe in a plain resource name.
export function encodeProductInputName(
  account: string,
  contentLanguage: string,
  feedLabel: string,
  offerId: string,
): string {
  const decoded = `${contentLanguage}~${feedLabel}~${offerId}`;
  const encoded = Buffer.from(decoded, 'utf8').toString('base64url'); // Node base64url is unpadded
  return `${account}/productInputs/${encoded}`;
}

// Runs `worker` over items with at most `concurrency` in flight at once.
// Replaces products.custombatch, which Merchant API no longer offers.
export async function runPool<T, R>(
  items: T[],
  concurrency: number,
  worker: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(items.length);
  if (!items.length) return results;
  let next = 0;
  const workers = Math.max(1, Math.min(concurrency, items.length));
  const runOne = async (): Promise<void> => {
    while (true) {
      const index = next;
      next += 1;
      if (index >= items.length) return;
      results[index] = await worker(items[index], index);
    }
  };
  await Promise.all(Array.from({ length: workers }, () => runOne()));
  return results;
}

export function createMerchantClient(auth: GoogleAuth): merchantapi_products_v1.Merchantapi {
  return google.merchantapi({ version: 'products_v1', auth });
}

function createDataSourcesClient(auth: GoogleAuth): merchantapi_datasources_v1.Merchantapi {
  return google.merchantapi({ version: 'datasources_v1', auth });
}

const API_DATA_SOURCE_DISPLAY_NAME = 'L1Print API Feed';

// Finds our API primary product data source (matched by display name), creating
// it if absent. Returns its resource name for use as the `dataSource` parameter.
export async function ensureApiDataSource(
  auth: GoogleAuth,
  account: string,
  feedLabel: string,
  contentLanguage: string,
): Promise<string> {
  const client = createDataSourcesClient(auth);

  let pageToken: string | undefined;
  do {
    const res = await client.accounts.dataSources.list({ parent: account, pageToken });
    for (const ds of res.data.dataSources ?? []) {
      const isApiPrimary = Boolean(ds.primaryProductDataSource) && !ds.fileInput;
      if (isApiPrimary && ds.displayName === API_DATA_SOURCE_DISPLAY_NAME && ds.name) {
        return ds.name;
      }
    }
    pageToken = res.data.nextPageToken ?? undefined;
  } while (pageToken);

  const created = await client.accounts.dataSources.create({
    parent: account,
    requestBody: {
      displayName: API_DATA_SOURCE_DISPLAY_NAME,
      // No fileInput => API data source. feedLabel/contentLanguage/countries are
      // required for products to have a target country; without countries they
      // sit forever in "Under review". Local listings are disabled because our
      // products have no physical-store inventory.
      primaryProductDataSource: {
        feedLabel,
        contentLanguage,
        countries: [feedLabel],
        destinations: [
          { destination: 'FREE_LOCAL_LISTINGS', state: 'DISABLED' },
          { destination: 'FREE_LISTINGS', state: 'ENABLED' },
          { destination: 'SHOPPING_ADS', state: 'ENABLED' },
        ],
      },
    },
  });
  const name = created.data.name;
  if (!name) {
    throw new Error('Failed to create API data source: response had no name.');
  }
  return name;
}

export async function insertProductInput(ctx: MerchantContext, product: SchemaProduct) {
  return ctx.products.accounts.productInputs.insert({
    parent: ctx.account,
    dataSource: ctx.dataSource,
    requestBody: toProductInput(product, ctx.feedLabel),
  });
}

export async function deleteProductInput(ctx: MerchantContext, contentLanguage: string, offerId: string) {
  const name = encodeProductInputName(ctx.account, contentLanguage, ctx.feedLabel, offerId);
  return ctx.products.accounts.productInputs.delete({ name, dataSource: ctx.dataSource });
}

// --- Merchant API error classifiers (shared by the sync and delete tools) ---

// A productInputs.delete for an item that isn't in the target data source
// returns HTTP 404 ("resource ... was not found"). Treated as "already gone".
export function isNotFoundError(error: unknown): boolean {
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

// A productInputs.delete against the wrong data source returns HTTP 400 with
// reason "INVALID_DATA_SOURCE_DOES_NOT_MATCH_ITEM": the item exists but is owned
// by a different source (e.g. the legacy Content API feed mid-migration). Not a
// retryable failure -- we simply cannot manage it from our data source.
export function isForeignDataSourceError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const e = error as {
    code?: unknown;
    status?: unknown;
    response?: { data?: { error?: { details?: Array<{ metadata?: { REASON?: string } }> } } };
    message?: unknown;
  };
  const is400 = e.code === 400 || e.code === '400' || e.status === 400;
  if (!is400) return false;
  const details = e.response?.data?.error?.details ?? [];
  if (details.some((d) => d?.metadata?.REASON === 'INVALID_DATA_SOURCE_DOES_NOT_MATCH_ITEM')) {
    return true;
  }
  const message = typeof e.message === 'string' ? e.message.toLowerCase() : '';
  return message.includes('does not belong to the given data source');
}
