# Local asset marks

Vydno uses the same `AssetLogos` renderer in the dashboard, portfolio, journal, asset details and pickers. All images are static same-origin files. The browser loads each required mark lazily; there is no runtime logo API, CDN fallback, or preview-only mark switch.

## Resolver

- Match the instrument's asset type and an explicit ticker or listing in `asset-logos.js`. Do not guess from the display name or remove exchange suffixes. For a Binance listing, use its declared quote currency to separate the known base ticker; the Binance picker already has the base ticker.
- The registry has 84 stock, 7 ETF and 17 crypto symbols. Several listings or instruments can share an image. ETF issuer marks are identified as such, not presented as fund-specific marks.
- If a symbol has no mapping, or an image fails to decode, use the neutral pictogram for its asset type. Asset names remain accessible; pictures are decorative inside the labeled wrapper.

## Provenance and size

`manifest.json` records the upstream origin, original and local SHA-256, and transformation for each of the 100 images. The pinned Simple Icons package is 11.15.0 (commit `0af835e2949a9222965522780e5e0810d3c53382`). Its npm archive measures 6,495,965 bytes and contains 3,146 SVGs; the application ships only the allowlisted files. The local image set is 156,475 bytes before transport compression. Four issuer-sourced raster marks are re-encoded to strip metadata. SVGs retain only allowlisted path geometry.

`LICENSE.md` and `DISCLAIMER.md` describe the upstream library. The software license does not establish brand-use clearance. The source record and local acceptance are not approval for a production rollout or a claim that every supported asset has a brand mark.

## Update and verify

1. Add an exact symbol-to-slug mapping in `asset-logos.js`, verifying the issuer, listing and asset type. Update the source/hash record in the vendor script when the asset is not in the pinned package.
2. Run `python ops/vendor_asset_logos.py` using the project Python. Review the source changes, licenses/guidelines, and new manifest. The app never runs the vendor command.
3. Run `node --test ops/test_asset_logos.cjs` to verify mapping, provenance, fallback, and safe markup. Run the `portfolio-30` stage of `ops/investments_pwa_acceptance.py` to verify all 30 synthetic positions in Chromium. The fixture changes only market data, not the logo catalog.
