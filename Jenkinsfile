#!/usr/bin/env groovy

// Fastly's internal CI pipeline: it builds and publishes Fastly's own images
// with Fastly's private Jenkins shared library and does not run outside
// Fastly. Public contributors use the GitHub Actions workflows in
// .github/workflows instead.

@Library('pipeline@v2-stable') _

// Builds the backend, frontend and admin-gateway images from their Dockerfiles
// (repository root is the build context).
def backendImage = env.FLA_BACKEND_IMAGE ?: 'fastly/fastly-log-analytics-backend'
def frontendImage = env.FLA_FRONTEND_IMAGE ?: 'fastly/fastly-log-analytics-frontend'
def adminGatewayImage = env.FLA_ADMIN_GATEWAY_IMAGE ?: 'fastly/fastly-log-analytics-admin-gateway'

def cache = true
def buildContainers = false
def makeRelease = false

// Override the ref pattern per job with FLA_BUILD_REF_PATTERN.
def buildRefPattern = env.FLA_BUILD_REF_PATTERN ?: '^(origin/|refs/tags/)?(main|release/.+|v[0-9]+.*)$'
def ref = getBuildRef()
if (ref.name =~ buildRefPattern) {
  cache = true
  buildContainers = true
}
// Only immutable Git tags should move release image tags, never version branches.
if (ref.name =~ '^refs/tags/v[0-9]+') {
  makeRelease = true
}

fastlyPipeline(script: this) {

  if (buildContainers) {
    if (!backendImage || !frontendImage || !adminGatewayImage) {
      error('FLA_BACKEND_IMAGE, FLA_FRONTEND_IMAGE and FLA_ADMIN_GATEWAY_IMAGE must be configured')
    }
    stage('Build Containers') {
      def commitTag = env.GIT_COMMIT ? env.GIT_COMMIT.take(12) : (env.BUILD_NUMBER ?: 'latest')
      def buildSha = env.GIT_COMMIT ?: ''
      def containers = [
        [
          imageName: backendImage,
          dockerFile: 'backend/Dockerfile',
          additionalBuildArgs: buildSha ? ["FLA_BUILD_SHA=${buildSha}"] : [],
          cache: cache,
          reproducibleDigest: true,
          tagImage: commitTag,
          pushImage: true,
          timeout: 45,
        ],
        [
          imageName: frontendImage,
          dockerFile: 'frontend/Dockerfile',
          cache: cache,
          reproducibleDigest: true,
          tagImage: commitTag,
          pushImage: true,
          timeout: 45,
        ],
        [
          imageName: adminGatewayImage,
          dockerFile: 'deploy/admin-gateway/Dockerfile',
          cache: cache,
          reproducibleDigest: true,
          tagImage: commitTag,
          pushImage: true,
          timeout: 15,
        ],
      ]
      fastlyDockerBuild(
        script: this,
        containers: containers,
        parallelBuild: true,
        submodules: false,
      )
      fastlyTagContainer(script: this,
        containerName: backendImage,
        containerVersion: "${commitTag}-${env.BUILD_NUMBER}",
        containerTag: [commitTag],
      )
      fastlyTagContainer(script: this,
        containerName: frontendImage,
        containerVersion: "${commitTag}-${env.BUILD_NUMBER}",
        containerTag: [commitTag],
      )
      fastlyTagContainer(script: this,
        containerName: adminGatewayImage,
        containerVersion: "${commitTag}-${env.BUILD_NUMBER}",
        containerTag: [commitTag],
      )
    }
  }
  if (makeRelease) {
    if (!backendImage || !frontendImage || !adminGatewayImage) {
      error('FLA_BACKEND_IMAGE, FLA_FRONTEND_IMAGE and FLA_ADMIN_GATEWAY_IMAGE must be configured')
    }
    stage('Tag Release') {
      def commitTag = env.GIT_COMMIT ? env.GIT_COMMIT.take(12) : (env.BUILD_NUMBER ?: 'latest')
      def releaseTag = ref.name.replaceFirst('^refs/tags/', '')
      if (!(releaseTag ==~ /^[A-Za-z0-9._-]+$/)) {
        error("Invalid tag ref: ${releaseTag}")
      }
      def releaseTags = [releaseTag, releaseTag.replaceFirst('^v', '')].unique()
      fastlyTagContainer(script: this,
        containerName: backendImage,
        containerVersion: commitTag,
        containerTag: releaseTags,
      )
      fastlyTagContainer(script: this,
        containerName: frontendImage,
        containerVersion: commitTag,
        containerTag: releaseTags,
      )
      fastlyTagContainer(script: this,
        containerName: adminGatewayImage,
        containerVersion: commitTag,
        containerTag: releaseTags,
      )
    }
  }
}
