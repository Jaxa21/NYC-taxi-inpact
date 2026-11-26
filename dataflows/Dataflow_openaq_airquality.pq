let
    BaseUrl = "https://api.openaq.org",
    PageLimit = 1000,
    RetryStatuses = {429, 500, 502, 503, 504},
    SensorIds = List.Distinct(List.Transform(Sensors[sensor_id], Number.From)),

    FirstYear = Date.Year(Date.FromText(DateFrom)),
    LastYear = Date.Year(DateTime.Date(DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()))),
    Windows = List.Transform(
        {FirstYear..LastYear},
        (year) => [
            From = if year = FirstYear then DateFrom else Text.From(year) & "-01-01",
            To = Text.From(year + 1) & "-01-01"
        ]
    ),

    Request = (sensorId as number, dateWindow as record, pageNumber as number) as binary =>
        let
            Options = [
                RelativePath = "v3/sensors/" & Number.ToText(sensorId) & "/days",
                Query = [
                    date_from = dateWindow[From], date_to = dateWindow[To],
                    limit = Number.ToText(PageLimit), page = Number.ToText(pageNumber)
                ],
                Headers = [#"X-API-Key" = OpenAQApiKey, Accept = "application/json"],
                ManualStatusHandling = RetryStatuses
            ],
            Attempt = (attempt as number) as binary =>
                let
                    Response = Web.Contents(BaseUrl, Options & [IsRetry = attempt > 1]),
                    Status = Value.Metadata(Response)[Response.Status]
                in
                    if not List.Contains(RetryStatuses, Status) then Response
                    else if attempt = 5 then error Error.Record(
                        "OpenAQ",
                        "HTTP " & Text.From(Status) & " after 5 attempts",
                        [Sensor = sensorId, From = dateWindow[From], Page = pageNumber]
                    )
                    else Function.InvokeAfter(() => @Attempt(attempt + 1), #duration(0, 0, 0, 10 * attempt))
        in
            Attempt(1),

    GetPage = (sensorId as number, window as record, page as number) as list =>
        Function.InvokeAfter(() => Json.Document(Request(sensorId, window, page))[results], #duration(0, 0, 0, 1)),

    GetWindow = (sensorId as number, window as record) as list =>
        List.Combine(
            List.Generate(
                () => [Page = 1, Rows = GetPage(sensorId, window, 1)],
                each List.Count([Rows]) > 0,
                each if List.Count([Rows]) < PageLimit
                    then [Page = [Page] + 1, Rows = {}]
                    else [Page = [Page] + 1, Rows = GetPage(sensorId, window, [Page] + 1)],
                each [Rows]
            )
        ),

    GetAllPages = (sensorId as number) as list =>
        List.Transform(
            List.Combine(List.Transform(Windows, (window) => GetWindow(sensorId, window))),
            (row) => Record.AddField(row, "sensor_id", sensorId)
        ),

    AllDays = List.Combine(List.Transform(SensorIds, GetAllPages)),

    Field = (record as nullable record, path as list) as any =>
        List.Accumulate(path, record, (current, name) => if current = null then null else Record.FieldOrDefault(current, name, null)),

    AsRecords = List.Transform(
        AllDays,
        (row) => [
            sensor_id = row[sensor_id],
            parameter = Field(row, {"parameter", "name"}),
            units = Field(row, {"parameter", "units"}),
            datetime_from_local = Field(row, {"period", "datetimeFrom", "local"}),
            summary_avg = Field(row, {"summary", "avg"}),
            summary_max = Field(row, {"summary", "max"}),
            observed_count = Field(row, {"coverage", "observedCount"}),
            percent_complete = Field(row, {"coverage", "percentComplete"}),
            has_flags = Field(row, {"flagInfo", "hasFlags"})
        ]
    ),
    AsTable = Table.FromRecords(
        AsRecords,
        type table [
            sensor_id = Int64.Type, parameter = text, units = text, datetime_from_local = text,
            summary_avg = number, summary_max = number, observed_count = Int64.Type,
            percent_complete = number, has_flags = logical
        ]
    ),

    LoadTime = DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()),
    WithLoadTime = Table.AddColumn(AsTable, "_loaded_at", each LoadTime, type datetime),
    WithLoadDate = Table.AddColumn(WithLoadTime, "_load_date", each DateTime.Date(LoadTime), type date),
    WithSource = Table.AddColumn(WithLoadDate, "_source", each BaseUrl & "/v3/sensors/{id}/days", type text)
in
    WithSource
