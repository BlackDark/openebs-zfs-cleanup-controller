# Changelog

All notable changes to this project will be documented in this file.


## [0.1.7](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.6...v0.1.7) (2026-12-26)


### Bug Fixes

* **checker:** synchronize cache, match non-CSI PVs, and drop duplicate population ([97e5a96](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/97e5a9684ceb89f31ed2282cef25a4237695e499))
* **cmd,config,metrics:** use uncached readiness probes and tighten startup ([f0a7bac](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/f0a7bacc13941caf102e536c5710c8a238946ba3))
* **controller:** guard nil cleanup result and re-check preserve on delete ([39d91d5](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/39d91d5eb598ed72dc3abcb288bef85474419f9a))
* **controller:** stop blocking reconciliation on deletion polling ([a9e0bea](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/a9e0bead86edb7633ceda3aae43b86ad421d6a59))
* make deploy applies the controller manifests ([#86](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/86)) ([e42dbce](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/e42dbce8cb6ba008d97c5047344d7fbde6a78875))


### Performance

* **controller,checker,client:** index PVs, skip read throttling in controller mode, and serve readiness from watch cache ([104ce89](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/104ce896d3d4e5041a1615cc43a3dc59394bc59a))

## [0.1.6](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.5...v0.1.6) (2026-12-22)


### Bug Fixes

* apply the port, leader election and log format settings ([#83](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/83)) ([688a166](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/688a16625aefc29ebcf22c457ff5f3085350f47f))
* **deps:** update all go updates (without major) ([5ff6a68](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/5ff6a681d3e02006e0bcea36f1e0cd0efd3ea9cb))
* **deps:** update all go updates (without major) ([dd87e11](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/dd87e110e2304805c5c4fb0dc1c72997b858eb83))
* **deps:** update all go updates (without major) ([#27](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/27)) ([6f1cd60](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/6f1cd60aabc1662c3dc1f5374a264b49ea8824e1))
* **deps:** update all go updates (without major) ([#31](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/31)) ([df17a45](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/df17a451896e2e7eb5d05a21ace7f375c0e99a9e))
* **deps:** update kubernetes monorepo to v0.37.3 ([35bc9ff](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/35bc9ff17e5066b772d3fefa4b0990bc9c15efd4))
* **deps:** update kubernetes monorepo to v0.37.3 ([5de58ea](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/5de58ea9ca7969124c8cd6d6f89802343bd15b15))
* **deps:** update kubernetes monorepo to v0.37.4 ([7049d8d](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/7049d8d2de935377efdb639cf3ab390f908b13f6))
* **deps:** update kubernetes monorepo to v0.37.4 ([f509743](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/f50974342d8984abdb422c753b5d468d30659a4e))
* **deps:** update module sigs.k8s.io/controller-runtime to v0.25.3 ([b9ba4fb](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/b9ba4fb20e0ab1718764770af3c214b6530068d0))
* **deps:** update module sigs.k8s.io/controller-runtime to v0.25.3 ([1435e39](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/1435e39fc1044ada54d043170632bb49d5e8d1ca))
* keep the cleanup inside the configured filters ([#82](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/82)) ([e844ad0](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/e844ad055436a829dd1b5562e246592f009741d5))
* stop on unparsable configuration and say why ([#85](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/85)) ([7d977cc](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/7d977cccdc113803845d27ba8cf01adb9b177deb))

## [0.1.5](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.4...v0.1.5) (2026-07-20)

### Bug Fixes

* **deps:** update all go updates (without major) ([540f014](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/540f014a1a9dfb802f8935b850033f165b3bbaa1))
* **deps:** update all go updates (without major) ([#15](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/15)) ([c4eda5c](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/c4eda5cb5dd67a75dda49bd6f53de6a4d5e4568e))
* re-enable helm chart releaser with correct trigger ([646a01e](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/646a01e59d022bf932748dbe00c8ed8bb7c7c8ea))
* replace deprecated controller-runtime scheme.Builder ([9d0a04c](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/9d0a04c986afb1f6471ecfe1d6edd50fe70e8806))

## [0.1.4](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.3...v0.1.4) (2026-03-04)

### Bug Fixes

* skip ZFSVolumes with Retain reclaim policy; reduce log verbosity ([db0e882](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/db0e8829a23f227ca9e791b09589d07386efcb4f))
* sync helm chart appVersion and fix release/workflow issues ([0a49d76](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/0a49d7677808720bc54777fcc3f1ca9588d5dc9d))
* use sed instead of sd in release-it hook (sd not available in CI) ([92f13fe](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/92f13fe71cf3a44b3949f85b5d9dcf7b8d7ce94f))

## [0.1.3](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.2...v0.1.3) (2026-03-04)

### Bug Fixes

* **deps:** update all go updates (without major) ([#4](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/4)) ([c79514d](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/c79514df7e1bcfdc4c5e3aff2e1aa5caa5663185))
* **deps:** update all go updates (without major) to v0.35.2 ([#11](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/11)) ([74a2bea](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/74a2beac127f169078103e22027b1bcf10fc88ff))
* **deps:** update module sigs.k8s.io/controller-runtime to v0.23.1 ([#9](https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/9)) ([9245878](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/9245878772f12bf0dca53fe767c23a4449f430ca))
* update helm chart ([bb1eedc](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/bb1eedc0800ba9078fa9aa9468b5185204aad2ac))

## [0.1.2](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.1...v0.1.2) (2025-09-06)

### Bug Fixes

* code ([77c9bfb](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/77c9bfbf33af7794dc01e7f1eb0bdde9b0783ba9))
* controller ([9288d55](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/9288d55b8dbbf665b5bdd64ac5e420b74ccaac9c))

## [0.1.1](https://github.com/BlackDark/openebs-zfs-cleanup-controller/compare/v0.1.0...v0.1.1) (2025-09-06)

### Bug Fixes

* lint errors ([99b7985](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/99b7985b4c311aa5d0d187462c4cbde4b5352f1d))
* update pv searching ([70544fa](https://github.com/BlackDark/openebs-zfs-cleanup-controller/commit/70544fa0325ae62805194c322b8e6e6b76847ba5))

## 0.0.1 (2025-09-06)
