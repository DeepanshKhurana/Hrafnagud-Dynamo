box::use(
  plumber[...],
  config[
    get
  ],
  dplyr[
    arrange,
    case_when,
    filter,
    group_by,
    mutate,
    n,
    select,
    slice,
    summarise
  ],
  lubridate[
    ymd
  ],
  tidyr[
    complete
  ],
  memoise[
    memoise
  ],
  glue[
    glue
  ],
  checkmate[
    assert_subset
  ],
  jsonlite[
    fromJSON,
    toJSON
  ],
  httr2[
    resp_body_string,
    resp_status
  ],
  supabaseR[
    sb_db_connect,
    sb_db_delete,
    sb_db_insert,
    sb_db_query,
    sb_db_read,
    sb_db_schema
  ],
)

sb_db_connect()

options(
  scipen = 999
)

database_utils <- get("database_utils")

assert_subset(
  database_utils,
  c(
    "dynamodb",
    "supabase"
  )
)

if (database_utils == "supabase") {
  box::use(
    utils/supabase_utils[ # nolint
      get_staleness,
      get_cron_time,
      get_next_id,
      build_table_row,
      create_table_row,
      update_table_row
    ],
  )
}

box::use(
  utils/robin_utils[ # nolint
    load_sheet
  ],
  utils/midas_utils[ # nolint
    get_mmtc_price,
    get_bullions_price
  ],
  utils/ebenezer_utils[ # nolint
    ebenezer_get
  ],
  utils/fogg_utils[ # nolint
    get_labelled_tasks_df,
    get_tasks_analysis
  ],
  utils/icarus_utils[ #nolint
    get_flight_data
  ],
  utils/webster_utils[ #nolint
    get_word_of_the_day
  ],
  utils/aang_utils[ #nolint
    get_air_quality
  ],
)

# Helper ----

#' Function to help with API Authentication
#' @param res the response object from Plumber
#' @param req the request object from Plumber
#' @param FUN the function call if authentication succeeds
#' @param ... params to pass to the function handler
auth_helper <- function(
  res,
  req,
  FUN, #nolint: object_name_linter
  ...
) {
  req_has_key <- "HTTP_X_API_KEY" %in% names(req)
  key_is_valid <- req$HTTP_X_API_KEY == Sys.getenv("API_KEY")
  environment_not_set <- nchar(Sys.getenv("API_KEY")) <= 1
  if (!req_has_key || !key_is_valid || environment_not_set) {
    res$body <- "Unauthorized"
    res$status <- 401
    return("Missing or invalid API key, or invalid configuration!")
  } else {
    memoised <- memoise(FUN) #nolint: object_name_linter
    memoised(
      ...
    )
  }
}

#' Retrieve cached API response from a database
#'
#' Fetches the most recent cached response from the specified cache table
#'
#' @param req_path Character. The request path for the cached response
#' @param cache_table Character. The name of the cache table
#' @param cache_schema Character. The schema of the cache table
#' @param cache_columns List. The columns to retrieve from the cache table
#'
#' @return A parsed JSON object representing the cached response
cache_helper <- function(
  req_path = NULL,
  cache_table = "hrafnagud_cache",
  cache_schema = "hrafnagud",
  cache_columns = list("response")
) {
  if (substr(req_path, 1, 1) == "/") {
    req_path <- substr(req_path, 2, nchar(req_path))
  }
  columns <- paste(unlist(cache_columns), collapse = ", ")
  sb_db_query(
    sql = glue(
      "SELECT {columns} FROM {cache_schema}.{cache_table}
       WHERE endpoint = '{req_path}'
       ORDER BY created_at DESC
       LIMIT 1"
    )
  ) |>
    as.character() |>
    fromJSON()
}

cache_new_row <- function(
  response,
  req
) {
  endpoint <- substr(req$PATH_INFO, 2, nchar(req$PATH_INFO))
  row <- build_table_row(
    table_name = "hrafnagud_cache",
    input_list = list(
      endpoint = endpoint,
      response = response |>
        toJSON(
          auto_unbox = TRUE,
          pretty = TRUE,
          null = "null"

        ),
      cron_time = glue("{get_cron_time()}:00")
    ),
    id = get_next_id("hrafnagud_cache")
  )
  sb_db_insert(
    table = "hrafnagud_cache",
    data = as.data.frame(row, stringsAsFactors = FALSE)
  )
}

# API Spec ----

#* @apiTitle Hrafnagud
#* @apiDescription An all-seeing API for personal use
#* @apiTag Health Health-check Endpoint
#* @apiTag CRUD DynamoDb Utility Endpoints
#* @apiTag Robin Custom Google Finance Ticker Endpoints
#* @apiTag Midas Custom Gold Price Crawler Endpoints
#* @apiTag Icarus Flight Data AviationStack Endpoints
#* @apiTag Livingston Trip-related Endpoints
#* @apiTag Ebenezer Finance-related Endpoints
#* @apiTag Fogg Todoist Task-related Endpoints
#* @apiTag Chronos Google Calendar-related Endpoints
#* @apiTag Webster Merriam-Webster Crawler Endpoints
#* @apiTag Aang Air Quality Endpoints

## Health ----

### Health Check ----

#* Health Check
#* @get /health
#* @tag Health
function() {
  "API is healthy!"
}

### Cache Staleness ----

#* Cache Staleness
#* @get /staleness
#* @param endpoint:chr The endpoint to check the age of
#* @tag Health
function(
  res,
  req,
  endpoint
) {
  auth_helper(
    res,
    req,
    get_staleness,
    endpoint
  )
}

## CRUD ----

### Schema ----

#* Schema
#* @param table_name:chr The table name to fetch the schema for.
#* @get /schema
#* @tag CRUD
function(
  res,
  req,
  table_name
) {
  auth_helper(
    res,
    req,
    sb_db_schema,
    table = table_name
  )
}

### Create ----

#* New row
#* @param table_name:chr The table name to add the row to.
#* @param input_list:[chr] The list of values to add in the row.
#* @put /create
#* @tag CRUD
function(
  res,
  req,
  table_name,
  input_list
) {
  auth_helper(
    res,
    req,
    create_table_row,
    table_name = table_name,
    input_list = as.list(input_list)
  )
}

### Read ----

#* Table
#* @param table_name:chr The table name to fetch data from.
#* @param limit:numeric The number of rows to limit at. Use 0 for all rows.
#* @get /read
#* @tag CRUD
function(
  res,
  req,
  table_name,
  limit
) {
  auth_helper(
    res,
    req,
    sb_db_read,
    table = table_name,
    limit = as.numeric(limit)
  )
}

### Update ----

#* Update row
#* @param table_name:chr The table name to modify the row in.
#* @param input_list:[chr] The list of values to add in the row.
#* @put /update
#* @tag CRUD
function(
  res,
  req,
  table_name,
  input_list
) {
  auth_helper(
    res,
    req,
    update_table_row,
    table_name = table_name,
    input_list = as.list(input_list)
  )
}

### Delete ----

#* Delete row
#* @param table_name:chr The table name to remove the row from.
#* @param row_key:numeric The index of the row to delete.
#* @delete /delete
#* @tag CRUD
function(
  res,
  req,
  table_name,
  row_key
) {
  auth_helper(
    res,
    req,
    sb_db_delete,
    table = table_name,
    where = list(id = as.numeric(row_key))
  )
}

## Icarus ----

### Flights ----

#* Flights
#* @param flight_iata:chr The IATA code of the flight e.g. UK616
#* @param flight_date:chr The flight date in YYYY-MM-DD format
#* @get /icarus/flights
#* @tag Icarus
function(
  res,
  req,
  flight_iata,
  flight_date
) {
  auth_helper(
    res,
    req,
    get_flight_data,
    flight_iata = flight_iata,
    flight_date = as.Date(flight_date)
  )
}

## Livingston ----

### Trips ----

#* Trips
#* @get /livingston/trips
#* @param cached:bool Whether to use cached data or not
#* @tag Livingston
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      sb_db_read,
      table = "livingston_trips"
    )
    cache_new_row(result, req)
    result
  }
}

### Details ----

#* Details
#* @get /livingston/details
#* @param trip_id:numeric The id of the trip to fetch details for
#* @tag Livingston
function(
  res,
  req,
  trip_id
) {
  data <- auth_helper(
    res,
    req,
    sb_db_read,
    table = "livingston_details"
  )
  data[
    as.numeric(data$trip_id) == as.numeric(trip_id),
  ]
}

### Counts ----

#* Counts
#* @get /livingston/counts
#* @param cached:bool Whether to use cached data or not
#* @tag Livingston
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      sb_db_read,
      table = "livingston_trips"
    )

    current <- Sys.Date()

    result <- result |>
      mutate(start = ymd(start_date),
             end = ymd(end_date)) |>
      mutate(trip_status = case_when(
        end < current ~ "Past",
        start <= current & end >= current ~ "Ongoing",
        start > current ~ "Upcoming"
      )) |>
      group_by(trip_status) |>
      summarise(trip_count = n()) |>
      complete(
        trip_status = c("Past", "Ongoing", "Upcoming"),
        fill = list(trip_count = 0)
      )

    cache_new_row(result, req)
    result
  }
}

### Soonest ----

#* Soonest
#* @get /livingston/soonest
#* @param cached:bool Whether to use cached data or not
#* @tag Livingston
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      sb_db_read,
      table = "livingston_trips"
    )

    result <- result |>
      mutate(start_date = as.Date(start_date)) |>
      filter(start_date >= Sys.Date()) |>
      arrange(start_date) |>
      slice(1)

    if (nrow(result) == 0) {
      result <- NULL
      countdown <- NULL
    } else {
      countdown <- as.numeric(
        difftime(
          result$start_date,
          Sys.Date(),
          units = "days"
        )
      )
    }

    result <- list(
      "trip" = result,
      "countdown" = countdown
    )

    cache_new_row(result, req)
    result
  }
}

## Robin ----

### Stocks ----

#* Stocks
#* @get /robin/stocks
#* @param cached:bool Whether to use cached data or not
#* @tag Robin
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      load_sheet,
      sheet_name = "Stocks"
    )
    cache_new_row(result, req)
    result
  }
}

### Funds ----

#* Funds
#* @get /robin/funds
#* @param cached:bool Whether to use cached data or not
#* @tag Robin
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      load_sheet,
      sheet_name = "Funds"
    )
    cache_new_row(result, req)
    result
  }
}

## Midas ----

### MMTC ----

#* MMTC
#* @get /midas/mmtc
#* @param cached:bool Whether to use cached data or not
#* @tag Midas
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      get_mmtc_price
    )
    cache_new_row(result, req)
    result
  }
}

### Bullions ----

#* Bullions
#* @get /midas/bullions
#* @param cached:bool Whether to use cached data or not
#* @tag Midas
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      get_bullions_price
    )
    cache_new_row(result, req)
    result
  }
}

## Ebenezer ----

ebenezer_portfolio <- get("ebenezer_portfolio")

#' Pass one Ebenezer API path through, with its own status and JSON body
#' @param res the response object from Plumber
#' @param req the request object from Plumber
#' @param ... path pieces and query for ebenezer_get
ebenezer_helper <- function(
  res,
  req,
  ...
) {
  resp <- auth_helper(
    res,
    req,
    ebenezer_get,
    ...
  )
  if (!inherits(resp, "httr2_response")) {
    return(toJSON(resp))
  }
  res$status <- resp_status(resp)
  resp_body_string(resp)
}

### Portfolios ----

#* The portfolios the Ebenezer token can read
#* @get /ebenezer/portfolios
#* @serializer contentType list(type = "application/json")
#* @tag Ebenezer
function(
  res,
  req
) {
  ebenezer_helper(res, req, "portfolios")
}

### Summary ----

#* Net worth, invested, gain, XIRR and what is owed, by section
#* @get /ebenezer/summary
#* @serializer contentType list(type = "application/json")
#* @tag Ebenezer
function(
  res,
  req
) {
  ebenezer_helper(res, req, "portfolios", ebenezer_portfolio, "summary")
}

### Holdings ----

#* Every holding with its value, cost and return
#* @get /ebenezer/holdings
#* @serializer contentType list(type = "application/json")
#* @tag Ebenezer
function(
  res,
  req
) {
  ebenezer_helper(res, req, "portfolios", ebenezer_portfolio, "holdings")
}

### Expenses ----

#* Spends for one month by category, and where each card stands
#* @get /ebenezer/expenses
#* @param month:chr The month as YYYY-MM; the current month when left out
#* @serializer contentType list(type = "application/json")
#* @tag Ebenezer
function(
  res,
  req,
  month = NULL
) {
  ebenezer_helper(
    res,
    req,
    "portfolios",
    ebenezer_portfolio,
    "expenses",
    query = list(month = month)
  )
}

### News ----

#* Judged news, newest first
#* @get /ebenezer/news
#* @param verdict:chr Only news with this verdict, such as signal or humbug
#* @serializer contentType list(type = "application/json")
#* @tag Ebenezer
function(
  res,
  req,
  verdict = NULL
) {
  ebenezer_helper(
    res,
    req,
    "portfolios",
    ebenezer_portfolio,
    "news",
    query = list(verdict = verdict)
  )
}

### Note ----

#* Ebenezer's note, one line of text per entry
#* @get /ebenezer/note
#* @serializer contentType list(type = "application/json")
#* @tag Ebenezer
function(
  res,
  req
) {
  ebenezer_helper(res, req, "portfolios", ebenezer_portfolio, "note")
}

## Chronos ----

### Events ----

#* Events
#* @get /chronos/events
#* @param cached:bool Whether to use cached data or not
#* @tag Chronos
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      sb_db_read,
      table = "chronos_cache"
    )
    cache_new_row(result, req)
    result
  }
}

### Events ----

#* Calendars
#* @get /chronos/calendars
#* @param cached:bool Whether to use cached data or not
#* @tag Chronos
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      sb_db_read,
      table = "chronos_calendars"
    )
    result <- result |>
      select(-url)
    cache_new_row(result, req)
    result
  }
}

## Fogg ----

### Today's Tasks ----

#* Today's Tasks
#* @get /fogg/tasks
#* @param cached:bool Whether to use cached data or not
#* @tag Fogg
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      get_labelled_tasks_df
    )
    cache_new_row(result, req)
    result
  }
}

### Today's Task Analysis ----

#* Today's Task Analysis
#* @get /fogg/analysis
#* @param cached:bool Whether to use cached data or not
#* @tag Fogg
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      get_tasks_analysis
    )
    cache_new_row(result, req)
    result
  }
}

## Webster ----

### Word of the Day ----

#* Word of the Day
#* @get /webster/today
#* @param cached:bool Whether to use cached data or not
#* @tag Webster
function(
  res,
  req,
  cached = FALSE
) {
  if (as.logical(cached)) {
    auth_helper(
      res,
      req,
      cache_helper,
      req_path = req$PATH_INFO
    )
  } else {
    result <- auth_helper(
      res,
      req,
      get_word_of_the_day
    )
    cache_new_row(result, req)
    result
  }
}

## Aang ----

### Air Quality ----

#* Air Quality
#*
#* CPCB's nearest reporting station inside India, Open-Meteo everywhere else.
#* Coordinates are required: the API runs nowhere near the reader.
#*
#* @get /aang/aqi
#* @param lat:numeric Latitude of the place to read, -90 to 90
#* @param lon:numeric Longitude of the place to read, -180 to 180
#* @serializer unboxedJSON
#* @tag Aang
function(
  res,
  req,
  lat,
  lon
) {
  coords <- suppressWarnings(
    c(
      as.numeric(lat),
      as.numeric(lon)
    )
  )
  invalid <- any(is.na(coords)) ||
    abs(coords[1]) > 90 ||
    abs(coords[2]) > 180

  if (invalid) {
    res$status <- 400
    list(error = "lat and lon must be valid coordinates")
  } else {
    auth_helper(
      res,
      req,
      get_air_quality,
      lat = coords[1],
      lon = coords[2]
    )
  }
}
