# The deployment zip: a local file (package_path) or a download checked against package_sha256.

locals {
  release_url = "https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases/download/v${var.package_version}/sfdc-run-events-${var.package_version}-${var.architecture}.zip"
  package_url = coalesce(var.package_url, local.release_url)
  download    = var.package_path == null
}

# Downloads the zip into the module directory and checks its SHA-256 before Terraform uses it.
# A file already there with the right checksum is reused.
data "external" "package" {
  count = local.download ? 1 : 0

  program = ["bash", "${path.module}/fetch_package.sh"]
  query = {
    url    = local.package_url
    sha256 = coalesce(var.package_sha256, "missing")
    dest   = "${path.module}/.packages/${coalesce(var.package_sha256, "missing")}.zip"
  }
}

locals {
  package_file = local.download ? data.external.package[0].result.path : var.package_path
}
