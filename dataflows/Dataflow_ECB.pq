let
    Source = Csv.Document(
        Web.Contents(
            "https://data-api.ecb.europa.eu",
            [RelativePath = "service/data/EXR/D.USD.EUR.SP00.A", Query = [format = "csvdata", startPeriod = "2018-12-01"]]
        ),
        [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]
    ),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Kept = Table.SelectColumns(Promoted, {"TIME_PERIOD", "OBS_VALUE"}),
    Typed = Table.TransformColumnTypes(Kept, {{"TIME_PERIOD", type text}, {"OBS_VALUE", type text}}),

    LoadTime = DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()),
    WithLoadTime = Table.AddColumn(Typed, "_loaded_at", each LoadTime, type datetime),
    WithLoadDate = Table.AddColumn(WithLoadTime, "_load_date", each DateTime.Date(LoadTime), type date),
    WithSource = Table.AddColumn(WithLoadDate, "_source", each "ECB EXR.D.USD.EUR.SP00.A", type text)
in
    WithSource
