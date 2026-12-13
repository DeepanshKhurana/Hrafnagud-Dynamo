box::use(
  httr2[
    request,
    req_auth_bearer_token,
    req_error,
    req_perform,
    req_timeout,
    req_url_path_append,
    req_url_query
  ],
)

EBENEZER_URL <- "https://ebenezer.hrafnagud.me/api/v1" # nolint: object_name_linter, line_length_linter.

#' Read one path of the Ebenezer API
#'
#' Error statuses come back as responses, not errors, so the caller can pass
#' Ebenezer's own status and message through.
#'
#' @param ... Path pieces under /api/v1, such as "portfolios", slug, "summary"
#' @param query Named list of query values; NULL ones are left out
#' @return The httr2 response
#' @export
ebenezer_get <- function(
  ...,
  query = list()
) {
  request(EBENEZER_URL) |>
    req_url_path_append(...) |>
    req_url_query(!!!query) |>
    req_auth_bearer_token(Sys.getenv("EBENEZER_TOKEN")) |>
    req_error(is_error = function(resp) FALSE) |>
    req_timeout(30) |>
    req_perform()
}
