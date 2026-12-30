# Changelog

## [0.2.0](https://github.com/brbrown25/connect-transforms/compare/v0.1.0...v0.2.0) (2026-12-30)


### Features

* **gha:** adding in actions for pr and release. NOTICKET. ([d09890b](https://github.com/brbrown25/connect-transforms/commit/d09890bc591c1633180accdf38d93bd4c165fb18))
* **src:** adding in inital commit of functionality. NOTICKET. ([1f60d28](https://github.com/brbrown25/connect-transforms/commit/1f60d2841c12848a0f62a1dbcb19dd987a0049fc))
* switch release flow to release-please + Maven Central ([#93](https://github.com/brbrown25/connect-transforms/issues/93)) ([cc4c57d](https://github.com/brbrown25/connect-transforms/commit/cc4c57d3f3ec66cdf88c662b641eb90b12794603)), refs [#77](https://github.com/brbrown25/connect-transforms/issues/77)
* wire up snapshot publishing ([06acd46](https://github.com/brbrown25/connect-transforms/commit/06acd469dddefd6550bf7414af65cf81d4ac4980))


### Bug Fixes

* **docker:** publish the image that the README documents. [#81](https://github.com/brbrown25/connect-transforms/issues/81) ([92001f7](https://github.com/brbrown25/connect-transforms/commit/92001f70276f09026ea968b17ad79dbc48cebfb1))
* remove dead TimestampConverter and fix wrong GitHub owner references ([02e3543](https://github.com/brbrown25/connect-transforms/commit/02e3543e083016b9d96b897df06426b26bfc9f4c))
* **transforms:** let Connect discover the transforms with ServiceLoader ([0e8540c](https://github.com/brbrown25/connect-transforms/commit/0e8540c46b3ceeb79893822887a68292d80ccfcb))
* **transforms:** stop logging every record at INFO ([87f449a](https://github.com/brbrown25/connect-transforms/commit/87f449ae6f2b152d7cd9382946b1609e7d13318f))


### Dependencies

* **actions:** bump actions/checkout from 4 to 6 ([50dceb4](https://github.com/brbrown25/connect-transforms/commit/50dceb4910598e26910b360f18558a83db4c457d))
* **actions:** bump actions/setup-java in /.github/actions/setup-build ([bbf884e](https://github.com/brbrown25/connect-transforms/commit/bbf884ebc25d5909ea41909d184881eb1f1f6b50))
* **actions:** bump actions/upload-artifact from 4 to 6 ([4e69ec2](https://github.com/brbrown25/connect-transforms/commit/4e69ec29858959af6d44be6700b3673b5af7cc8d))
* **actions:** bump actions/upload-artifact from 6 to 7 ([404e0af](https://github.com/brbrown25/connect-transforms/commit/404e0afa1c7e1f2b34e0db57e26309b076cfee17))
* **actions:** bump codecov/codecov-action from 4 to 5 ([4674184](https://github.com/brbrown25/connect-transforms/commit/4674184ba9aa9fe93a537fd62516b184dd5a3689))
* **actions:** bump codecov/codecov-action from 5 to 6 ([664f15b](https://github.com/brbrown25/connect-transforms/commit/664f15bcf7ae9c517dbb0fa1b97896aad3a1d80c))
* **actions:** bump dorny/test-reporter from 1 to 2 ([c1950e1](https://github.com/brbrown25/connect-transforms/commit/c1950e17e19d86b8e66357a29cab3f5f2ebaf6cc))
* **actions:** bump dorny/test-reporter from 2 to 3 ([b326e86](https://github.com/brbrown25/connect-transforms/commit/b326e86c2e20b26065628e41a82f33c79d06c164))
* **actions:** bump googleapis/release-please-action from 5.0.0 to 5.0.2 ([04c945b](https://github.com/brbrown25/connect-transforms/commit/04c945b021dcd11adf504bd400bfde322e66db4a))
* **actions:** bump googleapis/release-please-action from 5.0.2 to 5.0.4 ([d975d18](https://github.com/brbrown25/connect-transforms/commit/d975d18913c1ac541709fe6741410b07445c33bf))
* **actions:** bump gradle/actions/setup-gradle ([b107905](https://github.com/brbrown25/connect-transforms/commit/b107905336a12cf283f69b3f5e1283164074b602))
* **actions:** bump madrapps/jacoco-report from 1.6.1 to 1.7.2 ([06aebad](https://github.com/brbrown25/connect-transforms/commit/06aebade9c72c50a126bd3a5f64018a96aeb642c))
* **actions:** bump softprops/action-gh-release from 1 to 2 ([d033897](https://github.com/brbrown25/connect-transforms/commit/d033897d830c3ac58a97f9cac53d5af5ccd4abc0))
* **actions:** bump softprops/action-gh-release from 2 to 3 ([e3338b8](https://github.com/brbrown25/connect-transforms/commit/e3338b8c3efe90106fdf2e9e844485178ebba5d7))
* consolidate 16 open Dependabot PRs ([#84](https://github.com/brbrown25/connect-transforms/issues/84)) ([0f532d8](https://github.com/brbrown25/connect-transforms/commit/0f532d87ad02ebf42aaa9eea55c212cf86919cd3))
* **docker:** bump confluentinc/cp-kafka-connect from 7.5.3 to 8.1.1 ([1b70ef8](https://github.com/brbrown25/connect-transforms/commit/1b70ef88932e22b97f97ba9be3767bfa15bab133))
* **docker:** bump confluentinc/cp-kafka-connect from 8.1.1 to 8.2.0 ([99fa86f](https://github.com/brbrown25/connect-transforms/commit/99fa86fedfc743659c0c01b602eaff1b025d9b25))
* **docker:** bump confluentinc/cp-kafka-connect from 8.3.0 to 8.4.1 ([4dca20b](https://github.com/brbrown25/connect-transforms/commit/4dca20b688a803e907081ccd06909edec5931dd6))
* **docker:** bump gradle from 8.5-jdk17 to 9.3-jdk17 ([891bdcb](https://github.com/brbrown25/connect-transforms/commit/891bdcbf7bc6ebd99797a6947036aa44cc0ff69b))
* **docker:** bump gradle from 9.3-jdk17 to 9.4-jdk17 ([bc24ce8](https://github.com/brbrown25/connect-transforms/commit/bc24ce8b40644d0bd6be7b8af2cf2e57f2650077))
* **docker:** bump gradle from 9.6-jdk17 to 9.9-jdk17 ([bfa9a50](https://github.com/brbrown25/connect-transforms/commit/bfa9a501300a40247c4578afc36b11c737823d66))
* **gradle:** bump com.diffplug.spotless from 6.25.0 to 8.1.0 ([1908d63](https://github.com/brbrown25/connect-transforms/commit/1908d63a7e3c496738e28d996d2fdb366459f56d))
* **gradle:** bump com.diffplug.spotless from 8.1.0 to 8.2.0 ([524cc69](https://github.com/brbrown25/connect-transforms/commit/524cc692751a9d344c09b11ec502d03ceb6532dc))
* **gradle:** bump com.diffplug.spotless from 8.2.0 to 8.2.1 ([d895d2b](https://github.com/brbrown25/connect-transforms/commit/d895d2ba82e48d0503a483f56cd6c333a73a985e))
* **gradle:** bump com.diffplug.spotless from 8.2.1 to 8.3.0 ([f652ea9](https://github.com/brbrown25/connect-transforms/commit/f652ea986509a420124dcf2c2ec742d7683f4ea4))
* **gradle:** bump com.diffplug.spotless from 8.3.0 to 8.4.0 ([3b3d3f0](https://github.com/brbrown25/connect-transforms/commit/3b3d3f098b7582a453ff113c572d45c79c9a351e))
* **gradle:** bump com.diffplug.spotless from 8.8.0 to 8.12.0 ([31f0942](https://github.com/brbrown25/connect-transforms/commit/31f0942b248aa8119c19d75e929702af9a312150))
* **gradle:** bump com.fasterxml.jackson.core:jackson-databind ([6594875](https://github.com/brbrown25/connect-transforms/commit/6594875fbe6b5c9ceea54a9b413a9949b58f6a69))
* **gradle:** bump com.fasterxml.jackson.core:jackson-databind ([8ab652b](https://github.com/brbrown25/connect-transforms/commit/8ab652be0ab10c33b1d0af75b8e09576e4f2a314))
* **gradle:** bump com.fasterxml.jackson.core:jackson-databind ([81a0f03](https://github.com/brbrown25/connect-transforms/commit/81a0f03a05d8078a7f3019c43d864d9289a9065e))
* **gradle:** bump com.fasterxml.jackson.core:jackson-databind ([f93857d](https://github.com/brbrown25/connect-transforms/commit/f93857d7e0d9178eb2c2503377b40002fe864e59))
* **gradle:** bump com.google.protobuf from 0.10.0 to 0.10.1 ([b4eb0aa](https://github.com/brbrown25/connect-transforms/commit/b4eb0aa70b9fe9744516bfc92cba662993f02321))
* **gradle:** bump com.google.protobuf from 0.9.4 to 0.9.6 ([3211a2a](https://github.com/brbrown25/connect-transforms/commit/3211a2a649216cc7eba5cd37dd61af59065d6059))
* **gradle:** bump gradle-wrapper from 9.3.0 to 9.3.1 ([de059de](https://github.com/brbrown25/connect-transforms/commit/de059de4c047ef7f9e56120fe3c10e1a49ff2226))
* **gradle:** bump gradle-wrapper from 9.3.1 to 9.4.0 ([3ff87a5](https://github.com/brbrown25/connect-transforms/commit/3ff87a5f04f86abe2289bf0d949cf81b7e4c4644))
* **gradle:** bump gradle-wrapper from 9.4.0 to 9.4.1 ([8eb71cf](https://github.com/brbrown25/connect-transforms/commit/8eb71cfd0a860629eed04eeaf6774dd046f698b6))
* **gradle:** bump gradle-wrapper from 9.6.1 to 9.9.4 ([3345e24](https://github.com/brbrown25/connect-transforms/commit/3345e245046ad9bb47c51634d76d63a204cb9547))
* **gradle:** bump log4jVersion from 2.24.3 to 2.25.3 ([e078192](https://github.com/brbrown25/connect-transforms/commit/e07819283b5fa2c9ce318c0a70bca5c4590494dd))
* **gradle:** bump log4jVersion from 2.25.3 to 2.25.4 ([cf87483](https://github.com/brbrown25/connect-transforms/commit/cf874837d40e3ae05ff3d4e0ab5b3373be92120e))
* **gradle:** bump log4jVersion from 2.26.0 to 2.26.1 ([364012e](https://github.com/brbrown25/connect-transforms/commit/364012e0bb2553af4e550af776c61fbb6c271106))
* **gradle:** bump org.apache.avro:avro from 1.11.3 to 1.12.1 ([6c45e78](https://github.com/brbrown25/connect-transforms/commit/6c45e78fcd3aeb0d6417976adc5ef95eb4d6522a))
* **gradle:** bump org.apache.avro:avro from 1.12.1 to 1.12.2 ([afa0249](https://github.com/brbrown25/connect-transforms/commit/afa02498a19b9dc3983040959336128a0a35ea25))
* **gradle:** bump org.apache.httpcomponents.client5:httpclient5 ([60d6749](https://github.com/brbrown25/connect-transforms/commit/60d6749d36e14845c4f488dfe8d18a6f9b66ae2c))
* **gradle:** bump org.apache.httpcomponents.client5:httpclient5 ([1048e39](https://github.com/brbrown25/connect-transforms/commit/1048e390cb04d0ba722661cc374a71fa18cc7778))
* **gradle:** bump org.apache.httpcomponents.client5:httpclient5 ([9dae504](https://github.com/brbrown25/connect-transforms/commit/9dae504913f918ee964f19f880c11cda47db24a0))
* **gradle:** bump org.awaitility:awaitility ([37beac6](https://github.com/brbrown25/connect-transforms/commit/37beac6758c78d1ad7ce1485b10d82f5e0d0592d))
* **gradle:** bump org.junit.jupiter:junit-jupiter in the testing group ([40610ee](https://github.com/brbrown25/connect-transforms/commit/40610ee122401c838c89b8b122dfd39b2536fdf1))
* **gradle:** bump protobufVersion from 3.25.2 to 4.34.0 ([e460d23](https://github.com/brbrown25/connect-transforms/commit/e460d239f4c2aca7967ddcf45bfbb49b16fb569a))
* **gradle:** bump protobufVersion from 4.34.0 to 4.34.1 ([96029b4](https://github.com/brbrown25/connect-transforms/commit/96029b4fde38a21acdfb5d907b0abfb0c29b641a))
* **gradle:** bump protobufVersion from 4.35.1 to 4.36.2 ([b99d323](https://github.com/brbrown25/connect-transforms/commit/b99d323e2e4369c30c5c27ddf179cbdb5126351d))
* **gradle:** bump protobufVersion from 4.36.2 to 4.37.0 ([5afe935](https://github.com/brbrown25/connect-transforms/commit/5afe935e7d4ca7d430723846bb77954c9a3d9947))
* **gradle:** bump protobufVersion from 4.37.0 to 4.37.1 ([5fd23fc](https://github.com/brbrown25/connect-transforms/commit/5fd23fc3c1eef02fb06c40054ab449b234162aa0))
* **gradle:** bump slf4jVersion from 2.0.9 to 2.0.17 ([09b0e93](https://github.com/brbrown25/connect-transforms/commit/09b0e93e45e8d1322384b80d803155e66570293f))
* **gradle:** bump the confluent group with 8 updates ([c463992](https://github.com/brbrown25/connect-transforms/commit/c4639929b6a674f42d1afac8d68d1ac7f23c3d25))
* **gradle:** bump the confluent group with 8 updates ([8914638](https://github.com/brbrown25/connect-transforms/commit/8914638e44122b70ed6526a92bd5116a487477e4))
* **gradle:** bump the kafka group across 1 directory with 5 updates ([079c659](https://github.com/brbrown25/connect-transforms/commit/079c6594c14bdc717137c40d39ffe44dcb0592f2))
* **gradle:** bump the kafka group with 5 updates ([d97e49f](https://github.com/brbrown25/connect-transforms/commit/d97e49f8da63330329b123450c5a86ab76905c9e))
* **gradle:** bump the kafka group with 5 updates ([30354ec](https://github.com/brbrown25/connect-transforms/commit/30354ec74df5ca27d7d34e0b29005809e91e251f))
* **gradle:** bump the testing group with 2 updates ([21f3505](https://github.com/brbrown25/connect-transforms/commit/21f3505510742391039ef1baea95120522346566))
* **gradle:** bump the testing group with 5 updates ([a701891](https://github.com/brbrown25/connect-transforms/commit/a7018914d17d62fd4322507537663fe5a0a6fe3d))


### Refactoring

* consolidate StructToJson and StructToJsonDebug into one transform ([#86](https://github.com/brbrown25/connect-transforms/issues/86)) ([#92](https://github.com/brbrown25/connect-transforms/issues/92)) ([ec63f7a](https://github.com/brbrown25/connect-transforms/commit/ec63f7abfa1af58fca3af4388a349201492c9dc0))

## [Unreleased]
