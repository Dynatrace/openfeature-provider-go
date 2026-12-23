# Changelog

## [0.3.1](https://github.com/Dynatrace/openfeature-provider-go/compare/v0.3.0...v0.3.1) (2026-12-23)


### ✨ New Features

* **sse:** lifecycle and respective provider state. ref:AI-982 ([#64](https://github.com/Dynatrace/openfeature-provider-go/issues/64)) ([0997748](https://github.com/Dynatrace/openfeature-provider-go/commit/09977485b9c371a9ecd95e1d7893b4d106c93416))
* **sse:** message handling and single-flight. ref:AI-982 ([#48](https://github.com/Dynatrace/openfeature-provider-go/issues/48)) ([e8d0f3f](https://github.com/Dynatrace/openfeature-provider-go/commit/e8d0f3fe43e9debea0e3bd2cf1ff5e5aa5793329))
* **sse:** open SSE stream. ref:AI-982 ([#28](https://github.com/Dynatrace/openfeature-provider-go/issues/28)) ([a8a8bb6](https://github.com/Dynatrace/openfeature-provider-go/commit/a8a8bb6269f83b2638d67ad2bd37af8351c3b96a))
* **sse:** relax polling when the SSE stream connects. ref:AI-982 ([#36](https://github.com/Dynatrace/openfeature-provider-go/issues/36)) ([4d9953f](https://github.com/Dynatrace/openfeature-provider-go/commit/4d9953fdb7438abdfac27e32502c26a665ddb1dc))


### 🐛 Bug Fixes

* **deps:** bump github.com/klauspost/compress from 1.18.7 to 1.20.2 in /e2e ([#60](https://github.com/Dynatrace/openfeature-provider-go/issues/60)) ([d66865d](https://github.com/Dynatrace/openfeature-provider-go/commit/d66865dd8c896b398f0495e22e68fae3c40a9cbc))
* **deps:** bump the minor-and-patch group across 2 directories with 1 update ([#61](https://github.com/Dynatrace/openfeature-provider-go/issues/61)) ([934e9e6](https://github.com/Dynatrace/openfeature-provider-go/commit/934e9e67e05a2d7fcd6a63d0568878ee129cffa8))


### 🧹 Chore

* remove one-off release-as overrides ([#56](https://github.com/Dynatrace/openfeature-provider-go/issues/56)) ([c7c0dc4](https://github.com/Dynatrace/openfeature-provider-go/commit/c7c0dc41d4472f32564636cbe6a76fc545df7866))

## [0.3.0](https://github.com/Dynatrace/openfeature-provider-go/compare/v0.2.0-alpha...v0.3.0) (2026-12-03)


### ✨ New Features

* send per-evaluation flag version in metrics ([#53](https://github.com/Dynatrace/openfeature-provider-go/issues/53)) ([782b892](https://github.com/Dynatrace/openfeature-provider-go/commit/782b8924fe9f9766b9f2876cf8a7789baaf29b37))


### 🧹 Chore

* drop alpha prerelease; release-as next minor ([#55](https://github.com/Dynatrace/openfeature-provider-go/issues/55)) ([7b97c48](https://github.com/Dynatrace/openfeature-provider-go/commit/7b97c48ab0f9be347ee0ded573b9ca73b39d09e0))

## [0.2.0-alpha](https://github.com/Dynatrace/openfeature-provider-go/compare/v0.1.1-alpha...v0.2.0-alpha) (2026-11-24)


### ⚠ BREAKING CHANGES

* update flagd-core to the latest major ([#30](https://github.com/Dynatrace/openfeature-provider-go/issues/30))

### ✨ New Features

* bound cdn fetch duration and skip poll ticks that contend with an in-flight fetch ([#21](https://github.com/Dynatrace/openfeature-provider-go/issues/21)) ([60d2da4](https://github.com/Dynatrace/openfeature-provider-go/commit/60d2da489779ee742c6b35bd889c67eccfc8bfeb))
* read provider config from environment variables (ref: AI-1638) ([#42](https://github.com/Dynatrace/openfeature-provider-go/issues/42)) ([9f8d6c8](https://github.com/Dynatrace/openfeature-provider-go/commit/9f8d6c823c1a8f75b1c4506c2890f259f99b6353))
* update flagd-core to the latest major ([#30](https://github.com/Dynatrace/openfeature-provider-go/issues/30)) ([974ea45](https://github.com/Dynatrace/openfeature-provider-go/commit/974ea45dfbb5b5a7d954efa51593c0a24daa57fd))


### 🐛 Bug Fixes

* **deps:** bump github.com/open-feature/flagd/core from 0.19.2 to 0.19.3 in the minor-and-patch group across 1 directory ([#43](https://github.com/Dynatrace/openfeature-provider-go/issues/43)) ([6497f00](https://github.com/Dynatrace/openfeature-provider-go/commit/6497f00405df148b8c3bf8811c9554f816082764))
* **deps:** bump github.com/testcontainers/testcontainers-go from 0.44.0 to 0.45.0 in /e2e in the minor-and-patch group across 1 directory ([#34](https://github.com/Dynatrace/openfeature-provider-go/issues/34)) ([e6dbde7](https://github.com/Dynatrace/openfeature-provider-go/commit/e6dbde790fab6eb4d563365a4df0ab80d5e946d3))
* **deps:** bump the minor-and-patch group across 2 directories with 4 updates ([#32](https://github.com/Dynatrace/openfeature-provider-go/issues/32)) ([08998e3](https://github.com/Dynatrace/openfeature-provider-go/commit/08998e3dfcdd8bf6ffb8b072718667a9b3ec4585))


### 🧹 Chore

* bump fm-provider-test-harness to v1.2.0 and skip [@sse](https://github.com/sse) scenarios ([#27](https://github.com/Dynatrace/openfeature-provider-go/issues/27)) ([6939b6c](https://github.com/Dynatrace/openfeature-provider-go/commit/6939b6c3def63d5005b097453bf5c679811be2aa))
* bump fm-provider-test-harness to v1.3.0 ([#29](https://github.com/Dynatrace/openfeature-provider-go/issues/29)) ([7329214](https://github.com/Dynatrace/openfeature-provider-go/commit/7329214cff2c937ba73e53272677d5670c691f17))
* **deps:** bump github.com/moby/go-archive from 0.2.0 to 0.3.0 in /e2e ([#23](https://github.com/Dynatrace/openfeature-provider-go/issues/23)) ([6be995c](https://github.com/Dynatrace/openfeature-provider-go/commit/6be995c9cab004eff8a3887feab98a6682800922))
* **deps:** bump github.com/moby/sys/user from 0.4.0 to 0.4.1 in /e2e ([#24](https://github.com/Dynatrace/openfeature-provider-go/issues/24)) ([b0f2830](https://github.com/Dynatrace/openfeature-provider-go/commit/b0f2830cb578f8983c8b71c3409ebc5a9272817c))
* fix ci dead-end if no releases ([#41](https://github.com/Dynatrace/openfeature-provider-go/issues/41)) ([98b6bb1](https://github.com/Dynatrace/openfeature-provider-go/commit/98b6bb15ec64a933050c06780049f34de006383d))
* upgrade GitHub Actions to Node 24, ref: ASDY-27739 ([#18](https://github.com/Dynatrace/openfeature-provider-go/issues/18)) ([346b0c9](https://github.com/Dynatrace/openfeature-provider-go/commit/346b0c95dd22829915ea37fd3df6db137ba9c2a4))


### 📚 Documentation

* align README with the standard provider format ([#19](https://github.com/Dynatrace/openfeature-provider-go/issues/19)) ([3bdec25](https://github.com/Dynatrace/openfeature-provider-go/commit/3bdec2577cc5bbf919acd7081e60b0313a7138e8))

## [0.1.1-alpha](https://github.com/Dynatrace/openfeature-provider-go/compare/v0.1.0-alpha...v0.1.1-alpha) (2026-08-28)


### 🧹 Chore

* bump flagd-core to v0.16.2 ([#16](https://github.com/Dynatrace/openfeature-provider-go/issues/16)) ([5cd7d92](https://github.com/Dynatrace/openfeature-provider-go/commit/5cd7d922cdf797455250e9900e233d9dd6934c5a))

## [0.1.0-alpha](https://github.com/Dynatrace/openfeature-provider-go/compare/v0.0.2-alpha...v0.1.0-alpha) (2026-08-27)


### ⚠ BREAKING CHANGES

* rename WithMetricsURL to WithMetricsOrigin, accept origin-only value ([#14](https://github.com/Dynatrace/openfeature-provider-go/issues/14))

### ✨ New Features

* rename WithMetricsURL to WithMetricsOrigin, accept origin-only value ([#14](https://github.com/Dynatrace/openfeature-provider-go/issues/14)) ([9e61a22](https://github.com/Dynatrace/openfeature-provider-go/commit/9e61a221d2132bc741df7174957ddab8f650ec02))


### 🐛 Bug Fixes

* validate configOrigin is a bare origin, not just path-free ([#12](https://github.com/Dynatrace/openfeature-provider-go/issues/12)) ([15e6218](https://github.com/Dynatrace/openfeature-provider-go/commit/15e62181a035635930f88dac94154acbdce6992d))


### 🧹 Chore

* upgrade GitHub Actions to Node 24 compatible versions ([#11](https://github.com/Dynatrace/openfeature-provider-go/issues/11)) ([715cc8d](https://github.com/Dynatrace/openfeature-provider-go/commit/715cc8d59d53de3d9109673800045daf3c16a03e))

## [0.0.2-alpha](https://github.com/Dynatrace/openfeature-provider-go/compare/v0.0.1-alpha...v0.0.2-alpha) (2026-06-10)


### ✨ New Features

* CDN fetcher, polling manager, and internal package structure ([#3](https://github.com/Dynatrace/openfeature-provider-go/issues/3)) ([b739901](https://github.com/Dynatrace/openfeature-provider-go/commit/b739901a259ba7a53b1a6c94c6e3265d735b6142))
* DynatraceProvider — state machine, events, flagd-core evaluation ([#4](https://github.com/Dynatrace/openfeature-provider-go/issues/4)) ([f24ff5b](https://github.com/Dynatrace/openfeature-provider-go/commit/f24ff5b6cf81c214a1ee48306f00487763ed4eb4))
* evaluation metrics aggregation, hook, and flusher ([#8](https://github.com/Dynatrace/openfeature-provider-go/issues/8)) ([361ceba](https://github.com/Dynatrace/openfeature-provider-go/commit/361ceba537d5319d6f3d26a708d205c1b66fe0c8))
* scaffold module, CI, and provider stub ([#1](https://github.com/Dynatrace/openfeature-provider-go/issues/1)) ([64a47de](https://github.com/Dynatrace/openfeature-provider-go/commit/64a47dec5c295f0fc0d0877197bd76e673d88709))
* SDK key validation, CDN URL derivation, and retry strategy ([#2](https://github.com/Dynatrace/openfeature-provider-go/issues/2)) ([f8fc5af](https://github.com/Dynatrace/openfeature-provider-go/commit/f8fc5afc413d1b4ccd9c34f6ee391e144675237c))


### 🧹 Chore

* refactors for simplicity and go-ishness ([#9](https://github.com/Dynatrace/openfeature-provider-go/issues/9)) ([2ac7fa0](https://github.com/Dynatrace/openfeature-provider-go/commit/2ac7fa01a127d7fa37ec0553ddd7734b5b69e4a7))
