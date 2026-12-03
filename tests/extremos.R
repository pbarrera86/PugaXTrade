source("R/extremos_core.R")

# Synthetic cycles exercise both directions and give the quantile a sample.
close <- c(100, 104, 110, 105, 100, 104, 109, 105, 101, 105, 115, 110, 94, 97, 112, 107)
dates <- as.Date("2026-09-01") + seq_along(close) - 1L
zig <- function(n) ext_zigzag(dates[seq_len(n)], close[seq_len(n)], 0.03)
through_low <- zig(13)
stopifnot(!tail(through_low$confirmed, 1), is.na(tail(through_low$confirm_date, 1)))
through_confirmation <- zig(14)
minimum <- ext_local_signals(through_confirmation, 90, 2)
minimum <- minimum[minimum$date == dates[13], ]
stopifnot(nrow(minimum) == 1L, minimum$confirm_date == dates[14],
  minimum$price == 94, minimum$confirm_price == 97, minimum$qualified,
  isTRUE(all.equal(minimum$quantile, quantile(c(100/110-1, 101/109-1), 0.10, names=FALSE))))
later <- ext_local_signals(zig(length(close)), 90, 2)
stopifnot(identical(minimum, later[later$date == dates[13], ]),
  any(later$type == "max" & later$confirm_date > later$date, na.rm=TRUE))
stopifnot(all(is.na(ext_local_signals(zig(length(close)), 90, 50)$qualified)))

# A completed day is the same regardless of the application server's timezone.
before <- as.POSIXct("2026-10-06 19:59:00", tz="UTC")
after <- as.POSIXct("2026-10-06 20:16:00", tz="UTC")
stopifnot(ext_last_completed_day("PG", before) == as.Date("2026-10-05"),
  ext_last_completed_day("PG", after) == as.Date("2026-10-06"),
  ext_last_completed_day("WALMEX.MX", after) == as.Date("2026-10-05"))

# The local view works even when there are too few bars for wide-cycle metrics.
local({
  prices <- data.frame(date=dates[1:14], close=close[1:14])
  run <- ext_run_screener
  environment(run) <- environment()
  ext_get_prices <- function(...) prices
  res <- run("PG", min_caidas=2, modo="min")
  stopifnot(nrow(res$todos) == 0L, res$recent$Ticker == "PG",
    res$recent$confirm_date == dates[14], res$recent$sessions_since == 0L,
    res$recent$qualified)
})
cat("PASS: local extremes need confirmation and use prior swings only\n")
