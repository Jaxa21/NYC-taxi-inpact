let
    Source = Json.Document(
        Web.Contents(
            "https://api.worldbank.org",
            [RelativePath = "v2/country/USA/indicator/NY.GDP.MKTP.CD", Query = [format = "json", per_page = "1000"]]
        )
    ),
    PageInfo = Source{0},
    Rows = if PageInfo[pages] > 1
        then error Error.Record("World Bank", "More than one page – raise per_page", PageInfo)
        else Source{1},
    AsTable = Table.FromRecords(
        List.Transform(Rows, (row) => [date = row[date], value = row[value], country = row[countryiso3code]]),
        type table [date = text, value = nullable number, country = text]
    ),

    LoadTime = DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()),
    WithLoadTime = Table.AddColumn(AsTable, "_loaded_at", each LoadTime, type datetime),
    WithLoadDate = Table.AddColumn(WithLoadTime, "_load_date", each DateTime.Date(LoadTime), type date),
    WithSource = Table.AddColumn(WithLoadDate, "_source", each "World Bank NY.GDP.MKTP.CD USA", type text)
in
    WithSource
