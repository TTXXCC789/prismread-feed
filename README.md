# PrismRead Curated Feed

Public data-only relay feed & cloud bookshelf for **PrismRead (晶读英文)**, automatically updated every 6 hours via GitHub Actions (and immediately whenever `books/**` is pushed).

- Feed JSON: `curated_articles.json`
- Status Manifest: `manifest.json`
- Cloud Bookshelf Catalog: `books/catalog.json`
- CDN Entry (Zero-config fallback):
  - `https://fastly.jsdelivr.net/gh/TTXXCC789/prismread-feed@main/curated_articles.json`
  - `https://cdn.jsdelivr.net/gh/TTXXCC789/prismread-feed@main/curated_articles.json`
  - `https://gcore.jsdelivr.net/gh/TTXXCC789/prismread-feed@main/curated_articles.json`

## Cloud Bookshelf Distribution (EPUB)

Cloud EPUB catalog for in-app bookshelf distribution (`books/catalog.json`):

- Catalog JSON (China-accessible CDN fallback):
  - `https://fastly.jsdelivr.net/gh/TTXXCC789/prismread-feed@main/books/catalog.json`
  - `https://cdn.jsdelivr.net/gh/TTXXCC789/prismread-feed@main/books/catalog.json`
  - `https://gcore.jsdelivr.net/gh/TTXXCC789/prismread-feed@main/books/catalog.json`
  - `https://gh-proxy.com/https://raw.githubusercontent.com/TTXXCC789/prismread-feed/main/books/catalog.json`

---

## Domestic High-Speed Sync (Aliyun OSS / Tencent COS)

`scripts/sync_cloud_mirror.py` + `.github/workflows/update-feed.yml` automatically syncs `curated_articles.json`, `manifest.json`, `index.html`, and the entire `books/` directory (EPUBs, covers, `catalog.json`) to Aliyun OSS and/or Tencent COS. Binary files use SHA-256 metadata deduplication, and the uploaded `books/catalog.json` automatically prepends your domestic OSS/COS URL as `downloadUrls[0]` / `coverUrls[0]`.

Configure secrets in GitHub **Settings → Secrets and variables → Actions**:

### Option A: Aliyun OSS (阿里云 OSS，Bucket 设为公共读)

| Secret Name | Required | Example |
|---|---|---|
| `OSS_BUCKET` | Yes | `prismread-assets` |
| `OSS_ENDPOINT` | Yes | `oss-cn-hangzhou.aliyuncs.com` |
| `OSS_ACCESS_KEY_ID` | Yes | `LTAI5t...` |
| `OSS_ACCESS_KEY_SECRET` | Yes | `...` |
| `OSS_PREFIX` | Optional | `prismread` |
| `OSS_PUBLIC_BASE_URL` | Optional | `https://cdn.example.com/prismread` |

Default public URLs when `OSS_PREFIX=prismread`:
- `https://<OSS_BUCKET>.<OSS_ENDPOINT>/prismread/curated_articles.json`
- `https://<OSS_BUCKET>.<OSS_ENDPOINT>/prismread/books/catalog.json`

### Option B: Tencent COS (腾讯云 COS，存储桶设为公有读私有写)

| Secret Name | Required | Example |
|---|---|---|
| `COS_BUCKET` | Yes | `prismread-1250000000` |
| `COS_REGION` | Yes | `ap-guangzhou` |
| `COS_SECRET_ID` | Yes | `AKID...` |
| `COS_SECRET_KEY` | Yes | `...` |
| `COS_PREFIX` | Optional | `prismread` |
| `COS_PUBLIC_BASE_URL` | Optional | `https://cdn.example.com/prismread` |

Default public URLs when `COS_PREFIX=prismread`:
- `https://<COS_BUCKET>.cos.<COS_REGION>.myqcloud.com/prismread/curated_articles.json`
- `https://<COS_BUCKET>.cos.<COS_REGION>.myqcloud.com/prismread/books/catalog.json`
