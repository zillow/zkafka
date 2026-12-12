package zkafkasr

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
)

// largePropertyChangeRecord is a ~110-field nested Avro record modeled after a large
// production property-change payload (e.g. PropertyChangePayloadRecord), combining
// nested records, nullable unions, arrays of nested records, enums, and maps.
type largePropertyChangeRecord struct {
	EventID          string                    `avro:"event_id"`
	EventVersion     int32                     `avro:"event_version"`
	EventTimestampMs int64                     `avro:"event_timestamp_ms"`
	SourceSystem     string                    `avro:"source_system"`
	CorrelationID    *string                   `avro:"correlation_id"`
	ZPID             int64                     `avro:"zpid"`
	ParcelID         *string                   `avro:"parcel_id"`
	ChangeType       string                    `avro:"change_type"`
	IsActive         bool                      `avro:"is_active"`
	IsOffMarket      bool                      `avro:"is_off_market"`
	Address          largeAddressRecord        `avro:"address"`
	Valuation        largeValuationRecord      `avro:"valuation"`
	Listing          largeListingRecord        `avro:"listing"`
	Features         largeFeaturesRecord       `avro:"features"`
	Tax              largeTaxRecord            `avro:"tax"`
	Schools          []largeSchoolRecord       `avro:"schools"`
	Media            []largeMediaRecord        `avro:"media"`
	ExtraAttributes  map[string]string         `avro:"extra_attributes"`
	Metrics          map[string]float64        `avro:"metrics"`
	Audit            largeAuditRecord          `avro:"audit"`
	EvolutionNote    *string                   `avro:"evolution_note"`
}

type largeAddressRecord struct {
	StreetNumber   string  `avro:"street_number"`
	StreetDirPre   *string `avro:"street_dir_pre"`
	StreetName     string  `avro:"street_name"`
	StreetSuffix   *string `avro:"street_suffix"`
	StreetDirPost  *string `avro:"street_dir_post"`
	UnitPrefix     *string `avro:"unit_prefix"`
	UnitNumber     *string `avro:"unit_number"`
	City           string  `avro:"city"`
	County         string  `avro:"county"`
	State          string  `avro:"state"`
	ZipCode        string  `avro:"zip_code"`
	ZipPlus4       *string `avro:"zip_plus4"`
	Country        string  `avro:"country"`
	Latitude       float64 `avro:"latitude"`
	Longitude      float64 `avro:"longitude"`
	GeocodeQuality string  `avro:"geocode_quality"`
	CensusTract    *string `avro:"census_tract"`
	Neighborhood   *string `avro:"neighborhood"`
	Subdivision    *string `avro:"subdivision"`
	MetroArea      *string `avro:"metro_area"`
}

type largeValuationRecord struct {
	Zestimate            *int64   `avro:"zestimate"`
	ZestimateLow         *int64   `avro:"zestimate_low"`
	ZestimateHigh        *int64   `avro:"zestimate_high"`
	RentZestimate        *int64   `avro:"rent_zestimate"`
	RentZestimateLow     *int64   `avro:"rent_zestimate_low"`
	RentZestimateHigh    *int64   `avro:"rent_zestimate_high"`
	LastSoldPrice        *int64   `avro:"last_sold_price"`
	LastSoldTimestampMs  *int64   `avro:"last_sold_timestamp_ms"`
	PricePerSqFt         *float64 `avro:"price_per_sqft"`
	ThirtyDayChange      *int64   `avro:"thirty_day_change"`
	OneYearForecastPct   *float64 `avro:"one_year_forecast_pct"`
	ConfidenceScore      float32  `avro:"confidence_score"`
	ModelVersion         string   `avro:"model_version"`
	ValuationUpdatedMs   int64    `avro:"valuation_updated_ms"`
	CurrencyCode         string   `avro:"currency_code"`
}

type largeListingRecord struct {
	ListingID           *string  `avro:"listing_id"`
	MLSID               *string  `avro:"mls_id"`
	MLSName             *string  `avro:"mls_name"`
	ListingStatus       string   `avro:"listing_status"`
	ListPrice           *int64   `avro:"list_price"`
	OriginalListPrice   *int64   `avro:"original_list_price"`
	DaysOnMarket        *int32   `avro:"days_on_market"`
	CumulativeDOM       *int32   `avro:"cumulative_dom"`
	BrokerageName       *string  `avro:"brokerage_name"`
	ListingAgentName    *string  `avro:"listing_agent_name"`
	ListingAgentLicense *string  `avro:"listing_agent_license"`
	ListingAgentPhone   *string  `avro:"listing_agent_phone"`
	ListingAgentEmail   *string  `avro:"listing_agent_email"`
	VirtualTourURL      *string  `avro:"virtual_tour_url"`
	OpenHouseStartMs    *int64   `avro:"open_house_start_ms"`
	OpenHouseEndMs      *int64   `avro:"open_house_end_ms"`
	Description         *string  `avro:"description"`
	IsFeatured          bool     `avro:"is_featured"`
	IsNewConstruction   bool     `avro:"is_new_construction"`
	HOAFeeMonthly       *float64 `avro:"hoa_fee_monthly"`
}

type largeFeaturesRecord struct {
	HomeType          string   `avro:"home_type"`
	Bedrooms          *int32   `avro:"bedrooms"`
	Bathrooms         *float32 `avro:"bathrooms"`
	FullBathrooms     *int32   `avro:"full_bathrooms"`
	HalfBathrooms     *int32   `avro:"half_bathrooms"`
	LivingAreaSqFt    *int32   `avro:"living_area_sqft"`
	LotAreaSqFt       *int32   `avro:"lot_area_sqft"`
	YearBuilt         *int32   `avro:"year_built"`
	YearRenovated     *int32   `avro:"year_renovated"`
	Stories           *float32 `avro:"stories"`
	GarageSpaces      *int32   `avro:"garage_spaces"`
	ParkingSpaces     *int32   `avro:"parking_spaces"`
	HasPool           bool     `avro:"has_pool"`
	HasSpa            bool     `avro:"has_spa"`
	HasFireplace      bool     `avro:"has_fireplace"`
	HasCentralAir     bool     `avro:"has_central_air"`
	HasBasement       bool     `avro:"has_basement"`
	BasementSqFt      *int32   `avro:"basement_sqft"`
	RoofMaterial      *string  `avro:"roof_material"`
	ExteriorMaterial  *string  `avro:"exterior_material"`
	HeatingType       *string  `avro:"heating_type"`
	CoolingType       *string  `avro:"cooling_type"`
	FlooringTypes     []string `avro:"flooring_types"`
	Appliances        []string `avro:"appliances"`
	ArchitecturalKind *string  `avro:"architectural_kind"`
}

type largeTaxRecord struct {
	TaxYear              int32    `avro:"tax_year"`
	AssessedLandValue    *int64   `avro:"assessed_land_value"`
	AssessedImproveValue *int64   `avro:"assessed_improve_value"`
	AssessedTotalValue   *int64   `avro:"assessed_total_value"`
	AnnualTaxAmount      *float64 `avro:"annual_tax_amount"`
	TaxRateArea          *string  `avro:"tax_rate_area"`
	ZoningCode           *string  `avro:"zoning_code"`
	LegalDescription     *string  `avro:"legal_description"`
}

type largeSchoolRecord struct {
	SchoolID   string  `avro:"school_id"`
	Name       string  `avro:"name"`
	Level      string  `avro:"level"`
	Rating     *int32  `avro:"rating"`
	DistanceMi float64 `avro:"distance_mi"`
	IsAssigned bool    `avro:"is_assigned"`
}

type largeMediaRecord struct {
	MediaID   string  `avro:"media_id"`
	URL       string  `avro:"url"`
	Caption   *string `avro:"caption"`
	Width     int32   `avro:"width"`
	Height    int32   `avro:"height"`
	SortOrder int32   `avro:"sort_order"`
}

type largeAuditRecord struct {
	IngestedAtMs    int64   `avro:"ingested_at_ms"`
	ProcessedAtMs   int64   `avro:"processed_at_ms"`
	PipelineName    string  `avro:"pipeline_name"`
	PipelineVersion string  `avro:"pipeline_version"`
	BatchID         *string `avro:"batch_id"`
	TraceID         *string `avro:"trace_id"`
	PartitionKey    string  `avro:"partition_key"`
	AttemptNumber   int32   `avro:"attempt_number"`
}

func nullableField(name, typ string) map[string]any {
	return map[string]any{"name": name, "type": []any{"null", typ}, "default": nil}
}

func requiredField(name string, typ any) map[string]any {
	return map[string]any{"name": name, "type": typ}
}

func buildLargePropertyAvroSchema(includeEvolutionNote bool) string {
	fields := []any{
		requiredField("event_id", "string"),
		requiredField("event_version", "int"),
		requiredField("event_timestamp_ms", "long"),
		requiredField("source_system", "string"),
		nullableField("correlation_id", "string"),
		requiredField("zpid", "long"),
		nullableField("parcel_id", "string"),
		requiredField("change_type", "string"),
		requiredField("is_active", "boolean"),
		requiredField("is_off_market", "boolean"),
		requiredField("address", map[string]any{
			"type": "record",
			"name": "AddressRecord",
			"fields": []any{
				requiredField("street_number", "string"),
				nullableField("street_dir_pre", "string"),
				requiredField("street_name", "string"),
				nullableField("street_suffix", "string"),
				nullableField("street_dir_post", "string"),
				nullableField("unit_prefix", "string"),
				nullableField("unit_number", "string"),
				requiredField("city", "string"),
				requiredField("county", "string"),
				requiredField("state", "string"),
				requiredField("zip_code", "string"),
				nullableField("zip_plus4", "string"),
				requiredField("country", "string"),
				requiredField("latitude", "double"),
				requiredField("longitude", "double"),
				requiredField("geocode_quality", "string"),
				nullableField("census_tract", "string"),
				nullableField("neighborhood", "string"),
				nullableField("subdivision", "string"),
				nullableField("metro_area", "string"),
			},
		}),
		requiredField("valuation", map[string]any{
			"type": "record",
			"name": "ValuationRecord",
			"fields": []any{
				nullableField("zestimate", "long"),
				nullableField("zestimate_low", "long"),
				nullableField("zestimate_high", "long"),
				nullableField("rent_zestimate", "long"),
				nullableField("rent_zestimate_low", "long"),
				nullableField("rent_zestimate_high", "long"),
				nullableField("last_sold_price", "long"),
				nullableField("last_sold_timestamp_ms", "long"),
				nullableField("price_per_sqft", "double"),
				nullableField("thirty_day_change", "long"),
				nullableField("one_year_forecast_pct", "double"),
				requiredField("confidence_score", "float"),
				requiredField("model_version", "string"),
				requiredField("valuation_updated_ms", "long"),
				requiredField("currency_code", "string"),
			},
		}),
		requiredField("listing", map[string]any{
			"type": "record",
			"name": "ListingRecord",
			"fields": []any{
				nullableField("listing_id", "string"),
				nullableField("mls_id", "string"),
				nullableField("mls_name", "string"),
				requiredField("listing_status", "string"),
				nullableField("list_price", "long"),
				nullableField("original_list_price", "long"),
				nullableField("days_on_market", "int"),
				nullableField("cumulative_dom", "int"),
				nullableField("brokerage_name", "string"),
				nullableField("listing_agent_name", "string"),
				nullableField("listing_agent_license", "string"),
				nullableField("listing_agent_phone", "string"),
				nullableField("listing_agent_email", "string"),
				nullableField("virtual_tour_url", "string"),
				nullableField("open_house_start_ms", "long"),
				nullableField("open_house_end_ms", "long"),
				nullableField("description", "string"),
				requiredField("is_featured", "boolean"),
				requiredField("is_new_construction", "boolean"),
				nullableField("hoa_fee_monthly", "double"),
			},
		}),
		requiredField("features", map[string]any{
			"type": "record",
			"name": "FeaturesRecord",
			"fields": []any{
				requiredField("home_type", "string"),
				nullableField("bedrooms", "int"),
				nullableField("bathrooms", "float"),
				nullableField("full_bathrooms", "int"),
				nullableField("half_bathrooms", "int"),
				nullableField("living_area_sqft", "int"),
				nullableField("lot_area_sqft", "int"),
				nullableField("year_built", "int"),
				nullableField("year_renovated", "int"),
				nullableField("stories", "float"),
				nullableField("garage_spaces", "int"),
				nullableField("parking_spaces", "int"),
				requiredField("has_pool", "boolean"),
				requiredField("has_spa", "boolean"),
				requiredField("has_fireplace", "boolean"),
				requiredField("has_central_air", "boolean"),
				requiredField("has_basement", "boolean"),
				nullableField("basement_sqft", "int"),
				nullableField("roof_material", "string"),
				nullableField("exterior_material", "string"),
				nullableField("heating_type", "string"),
				nullableField("cooling_type", "string"),
				requiredField("flooring_types", map[string]any{"type": "array", "items": "string"}),
				requiredField("appliances", map[string]any{"type": "array", "items": "string"}),
				nullableField("architectural_kind", "string"),
			},
		}),
		requiredField("tax", map[string]any{
			"type": "record",
			"name": "TaxRecord",
			"fields": []any{
				requiredField("tax_year", "int"),
				nullableField("assessed_land_value", "long"),
				nullableField("assessed_improve_value", "long"),
				nullableField("assessed_total_value", "long"),
				nullableField("annual_tax_amount", "double"),
				nullableField("tax_rate_area", "string"),
				nullableField("zoning_code", "string"),
				nullableField("legal_description", "string"),
			},
		}),
		requiredField("schools", map[string]any{
			"type": "array",
			"items": map[string]any{
				"type": "record",
				"name": "SchoolRecord",
				"fields": []any{
					requiredField("school_id", "string"),
					requiredField("name", "string"),
					requiredField("level", "string"),
					nullableField("rating", "int"),
					requiredField("distance_mi", "double"),
					requiredField("is_assigned", "boolean"),
				},
			},
		}),
		requiredField("media", map[string]any{
			"type": "array",
			"items": map[string]any{
				"type": "record",
				"name": "MediaRecord",
				"fields": []any{
					requiredField("media_id", "string"),
					requiredField("url", "string"),
					nullableField("caption", "string"),
					requiredField("width", "int"),
					requiredField("height", "int"),
					requiredField("sort_order", "int"),
				},
			},
		}),
		requiredField("extra_attributes", map[string]any{"type": "map", "values": "string"}),
		requiredField("metrics", map[string]any{"type": "map", "values": "double"}),
		requiredField("audit", map[string]any{
			"type": "record",
			"name": "AuditRecord",
			"fields": []any{
				requiredField("ingested_at_ms", "long"),
				requiredField("processed_at_ms", "long"),
				requiredField("pipeline_name", "string"),
				requiredField("pipeline_version", "string"),
				nullableField("batch_id", "string"),
				nullableField("trace_id", "string"),
				requiredField("partition_key", "string"),
				requiredField("attempt_number", "int"),
			},
		}),
	}
	if includeEvolutionNote {
		fields = append(fields, nullableField("evolution_note", "string"))
	}

	doc := map[string]any{
		"type":      "record",
		"name":      "PropertyChangePayloadRecord",
		"namespace": "com.zillow.benchmark",
		"fields":    fields,
	}
	b, err := json.Marshal(doc)
	if err != nil {
		panic(fmt.Sprintf("marshal benchmark avro schema: %v", err))
	}
	return string(b)
}

func sampleLargePropertyChangeRecord() largePropertyChangeRecord {
	now := time.Unix(1733200000, 0).UnixMilli()
	return largePropertyChangeRecord{
		EventID:          "evt-8b9f7e12-4c3d-4a5b-9e6f-1234567890ab",
		EventVersion:     3,
		EventTimestampMs: now,
		SourceSystem:     "rmx-dcp-flink-compliance-go",
		CorrelationID:    new("corr-99887766"),
		ZPID:             48749425,
		ParcelID:         new("123456-7890"),
		ChangeType:       "LISTING_PRICE_UPDATED",
		IsActive:         true,
		IsOffMarket:      false,
		Address: largeAddressRecord{
			StreetNumber:   "1301",
			StreetDirPre:   new("2nd"),
			StreetName:     "Avenue",
			StreetSuffix:   new("Ave"),
			UnitPrefix:     new("Floor"),
			UnitNumber:     new("31"),
			City:           "Seattle",
			County:         "King",
			State:          "WA",
			ZipCode:        "98101",
			ZipPlus4:       new("2925"),
			Country:        "US",
			Latitude:       47.608013,
			Longitude:      -122.335167,
			GeocodeQuality: "ROOFTOP",
			CensusTract:    new("53033008100"),
			Neighborhood:   new("Downtown"),
			Subdivision:    new("Central Business District"),
			MetroArea:      new("Seattle-Tacoma-Bellevue"),
		},
		Valuation: largeValuationRecord{
			Zestimate:           new(int64(1250000)),
			ZestimateLow:        new(int64(1180000)),
			ZestimateHigh:       new(int64(1320000)),
			RentZestimate:       new(int64(4800)),
			RentZestimateLow:    new(int64(4400)),
			RentZestimateHigh:   new(int64(5200)),
			LastSoldPrice:       new(int64(985000)),
			LastSoldTimestampMs: new(now - 86400_000*365),
			PricePerSqFt:        new(568.18),
			ThirtyDayChange:     new(int64(12500)),
			OneYearForecastPct:  new(3.4),
			ConfidenceScore:     0.94,
			ModelVersion:        "zest-v2026.11",
			ValuationUpdatedMs:  now,
			CurrencyCode:        "USD",
		},
		Listing: largeListingRecord{
			ListingID:           new("lst-771122"),
			MLSID:               new("NWMLS-2244668"),
			MLSName:             new("NWMLS"),
			ListingStatus:       "FOR_SALE",
			ListPrice:           new(int64(1249000)),
			OriginalListPrice:   new(int64(1299000)),
			DaysOnMarket:        new(int32(14)),
			CumulativeDOM:       new(int32(14)),
			BrokerageName:       new("Pacific Northwest Realty"),
			ListingAgentName:    new("Jordan Taylor"),
			ListingAgentLicense: new("WA-987654"),
			ListingAgentPhone:   new("206-555-0142"),
			ListingAgentEmail:   new("jordan@example.com"),
			VirtualTourURL:      new("https://example.com/tour/48749425"),
			Description:         new("Bright modern residence with panoramic views of Elliott Bay and Mount Rainier."),
			IsFeatured:          true,
			IsNewConstruction:   false,
			HOAFeeMonthly:       new(425.50),
		},
		Features: largeFeaturesRecord{
			HomeType:          "SINGLE_FAMILY",
			Bedrooms:          new(int32(4)),
			Bathrooms:         new(float32(3.5)),
			FullBathrooms:     new(int32(3)),
			HalfBathrooms:     new(int32(1)),
			LivingAreaSqFt:    new(int32(2200)),
			LotAreaSqFt:       new(int32(5500)),
			YearBuilt:         new(int32(2016)),
			YearRenovated:     new(int32(2024)),
			Stories:           new(float32(2.0)),
			GarageSpaces:      new(int32(2)),
			ParkingSpaces:     new(int32(4)),
			HasPool:           false,
			HasSpa:            true,
			HasFireplace:      true,
			HasCentralAir:     true,
			HasBasement:       true,
			BasementSqFt:      new(int32(600)),
			RoofMaterial:      new("Composition"),
			ExteriorMaterial:  new("Cedar"),
			HeatingType:       new("Heat Pump"),
			CoolingType:       new("Central"),
			FlooringTypes:     []string{"Hardwood", "Tile", "Carpet"},
			Appliances:        []string{"Dishwasher", "Dryer", "Microwave", "Range", "Refrigerator", "Washer"},
			ArchitecturalKind: new("Contemporary"),
		},
		Tax: largeTaxRecord{
			TaxYear:              2026,
			AssessedLandValue:    new(int64(520000)),
			AssessedImproveValue: new(int64(680000)),
			AssessedTotalValue:   new(int64(1200000)),
			AnnualTaxAmount:      new(11840.25),
			TaxRateArea:          new("0010"),
			ZoningCode:           new("NR3"),
			LegalDescription:     new("LOT 12 BLK 4 SEATTLE HEIGHTS ADD"),
		},
		Schools: []largeSchoolRecord{
			{SchoolID: "sch-1", Name: "Lowell Elementary", Level: "Elementary", Rating: new(int32(8)), DistanceMi: 0.6, IsAssigned: true},
			{SchoolID: "sch-2", Name: "Meany Middle", Level: "Middle", Rating: new(int32(7)), DistanceMi: 1.3, IsAssigned: true},
			{SchoolID: "sch-3", Name: "Garfield High", Level: "High", Rating: new(int32(9)), DistanceMi: 1.8, IsAssigned: true},
		},
		Media: []largeMediaRecord{
			{MediaID: "m-1", URL: "https://photos.example.com/1.jpg", Caption: new("Front exterior"), Width: 1920, Height: 1080, SortOrder: 1},
			{MediaID: "m-2", URL: "https://photos.example.com/2.jpg", Caption: new("Kitchen"), Width: 1920, Height: 1080, SortOrder: 2},
			{MediaID: "m-3", URL: "https://photos.example.com/3.jpg", Caption: new("Primary suite"), Width: 1920, Height: 1080, SortOrder: 3},
		},
		ExtraAttributes: map[string]string{
			"feed_source":     "mls-direct",
			"compliance_tier": "gold",
			"region_shard":    "us-west-2",
		},
		Metrics: map[string]float64{
			"walk_score":    96.0,
			"transit_score": 99.0,
			"bike_score":    78.5,
		},
		Audit: largeAuditRecord{
			IngestedAtMs:    now - 50,
			ProcessedAtMs:   now,
			PipelineName:    "property-change-ingestor",
			PipelineVersion: "3.0.0",
			BatchID:         new("batch-0042"),
			TraceID:         new("4bf92f3577b34da6a3ce929d0e0e4736"),
			PartitionKey:    "48749425",
			AttemptNumber:   1,
		},
	}
}

type benchAvroReader struct {
	topic     string
	key       string
	payload   []byte
	marshaler zkafka.Marshaler
	limit     int64
	sent      atomic.Int64
}

func (r *benchAvroReader) Read(ctx context.Context) (*zkafka.Message, error) {
	if r.sent.Add(1) > r.limit {
		<-ctx.Done()
		return nil, nil
	}
	return &zkafka.Message{
		Key:       &r.key,
		Topic:     r.topic,
		Value:     r.payload,
		Marshaler: r.marshaler,
	}, nil
}

func (r *benchAvroReader) Close() error { return nil }

func (r *benchAvroReader) Assignments(context.Context) ([]zkafka.Assignment, error) { return nil, nil }

func setupLargeAvroBenchmark(b *testing.B) (zkafka.Marshaler, []byte, largePropertyChangeRecord) {
	b.Helper()
	cl, err := schemaregistry.NewClient(schemaregistry.NewConfig("mock://" + b.Name()))
	require.NoError(b, err)

	writerSchema := buildLargePropertyAvroSchema(false)
	readerSchema := buildLargePropertyAvroSchema(true)

	m, cleanup, err := NewAvroMarshaler(Config{
		Client:          cl,
		Serialization:   SerializationConfig{AutoRegisterSchemas: true, Schema: writerSchema},
		Deserialization: DeserializationConfig{Schema: readerSchema},
	})
	require.NoError(b, err)
	b.Cleanup(cleanup)

	sample := sampleLargePropertyChangeRecord()
	payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "property-changes", Value: sample})
	require.NoError(b, err)

	// Warm up one decode so schema resolution is cached, matching steady-state worker processing.
	var warmup largePropertyChangeRecord
	require.NoError(b, m.Unmarshal(zkafka.UnmarshalRequest{Topic: "property-changes", Data: payload, Target: &warmup}))
	require.Equal(b, sample.ZPID, warmup.ZPID)
	require.Equal(b, sample.Address.City, warmup.Address.City)
	require.Len(b, warmup.Schools, 3)

	return m, payload, sample
}

// BenchmarkWork_LargeAvroDecode benchmarks a real zkafka.Work worker reading and decoding
// a ~110-field nested Avro message with schema evolution through msg.Decode.
func BenchmarkWork_LargeAvroDecode(b *testing.B) {
	marshaler, payload, _ := setupLargeAvroBenchmark(b)

	reader := &benchAvroReader{
		topic:     "property-changes",
		key:       "48749425",
		payload:   payload,
		marshaler: marshaler,
		limit:     int64(b.N),
	}

	wf := zkafka.NewWorkFactory(zkafka.FakeClient{R: reader})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var processed atomic.Int64
	work, err := wf.CreateWithFunc(
		zkafka.ConsumerTopicConfig{
			Topic:     "property-changes",
			Marshaler: marshaler,
		},
		func(_ context.Context, msg *zkafka.Message) error {
			var rec largePropertyChangeRecord
			if err := msg.Decode(&rec); err != nil {
				return err
			}
			if processed.Add(1) == int64(b.N) {
				cancel()
			}
			return nil
		},
		zkafka.WithDisableCircuitBreaker(true),
	)
	require.NoError(b, err)

	b.ReportAllocs()
	b.ResetTimer()
	err = work.Run(ctx, nil)
	b.StopTimer()
	require.NoError(b, err)
	require.Equal(b, int64(b.N), processed.Load())
}

// BenchmarkAvroMarshaler_LargeSchema_Decode isolates Unmarshal cost on the large Avro schema.
func BenchmarkAvroMarshaler_LargeSchema_Decode(b *testing.B) {
	marshaler, payload, _ := setupLargeAvroBenchmark(b)
	req := zkafka.UnmarshalRequest{Topic: "property-changes", Data: payload}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var rec largePropertyChangeRecord
		req.Target = &rec
		if err := marshaler.Unmarshal(req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAvroMarshaler_LargeSchema_Encode isolates Marshal cost on the large Avro schema.
func BenchmarkAvroMarshaler_LargeSchema_Encode(b *testing.B) {
	marshaler, _, sample := setupLargeAvroBenchmark(b)
	req := zkafka.MarshalRequest{Topic: "property-changes", Value: sample}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := marshaler.Marshal(req); err != nil {
			b.Fatal(err)
		}
	}
}
