package tpch

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

// Config controls the deterministic generation of a TPC-H DataSet.
type Config struct {
	// Scale controls row counts relative to TPC-H SF=1 (where SF=1 has
	// 150,000 customers, 200,000 parts, 10,000 suppliers, 1,500,000 orders).
	// When explicit counts below are zero, they are derived from Scale with
	// sensible minimums so all 14 canonical queries produce non-empty results.
	Scale float64
	Seed  uint64

	Suppliers int
	Customers int
	Parts     int
	Orders    int

	// BatchSize is the number of rows per multi-row INSERT during Load.
	// Defaults to 64 when <= 0.
	BatchSize int
}

// DefaultTestConfig returns a fast, deterministic dataset configuration
// (150 orders, ~600 lineitems) suitable for race-enabled CI parity tests.
func DefaultTestConfig() Config {
	return Config{
		Scale:     0.0001,
		Seed:      0x70c4_2026_0000_0001,
		Suppliers: 30,
		Customers: 60,
		Parts:     50,
		Orders:    150,
		BatchSize: 64,
	}
}

// DefaultBenchConfig returns a larger dataset configuration (~1,000 orders,
// ~4,000 lineitems) suitable for analytical query benchmarks.
func DefaultBenchConfig() Config {
	return Config{
		Scale:     0.001,
		Seed:      0x70c4_2026_0000_0002,
		Suppliers: 60,
		Customers: 200,
		Parts:     150,
		Orders:    1000,
		BatchSize: 64,
	}
}

func (c Config) normalized() Config {
	out := c
	if out.Seed == 0 {
		out.Seed = 0x70c4_2026_0000_0001
	}
	if out.Scale <= 0 {
		out.Scale = 0.0001
	}
	if out.Suppliers <= 0 {
		out.Suppliers = max(25, int(10000*out.Scale))
	}
	if out.Customers <= 0 {
		out.Customers = max(50, int(150000*out.Scale))
	}
	if out.Parts <= 0 {
		out.Parts = max(40, int(200000*out.Scale))
	}
	if out.Orders <= 0 {
		out.Orders = max(150, int(1500000*out.Scale))
	}
	if out.BatchSize <= 0 {
		out.BatchSize = 64
	}
	return out
}

// Region represents a row in the TPC-H region table.
type Region struct {
	RegionKey int64
	Name      string
	Comment   string
}

// Nation represents a row in the TPC-H nation table.
type Nation struct {
	NationKey int64
	Name      string
	RegionKey int64
	Comment   string
}

// Supplier represents a row in the TPC-H supplier table.
// AcctBalCents is stored in exact hundredths (cents).
type Supplier struct {
	SuppKey      int64
	Name         string
	Address      string
	NationKey    int64
	Phone        string
	AcctBalCents int64
	Comment      string
}

// Customer represents a row in the TPC-H customer table.
// AcctBalCents is stored in exact hundredths (cents).
type Customer struct {
	CustKey      int64
	Name         string
	Address      string
	NationKey    int64
	Phone        string
	AcctBalCents int64
	MktSegment   string
	Comment      string
}

// Part represents a row in the TPC-H part table.
// RetailPriceCents is stored in exact hundredths (cents).
type Part struct {
	PartKey          int64
	Name             string
	Mfgr             string
	Brand            string
	Type             string
	Size             int64
	Container        string
	RetailPriceCents int64
	Comment          string
}

// PartSupp represents a row in the TPC-H partsupp table.
// SupplyCostCents is stored in exact hundredths (cents).
type PartSupp struct {
	PartKey         int64
	SuppKey         int64
	AvailQty        int64
	SupplyCostCents int64
	Comment         string
}

// Order represents a row in the TPC-H orders table.
// TotalPriceCents is stored in exact hundredths (cents).
type Order struct {
	OrderKey        int64
	CustKey         int64
	OrderStatus     string
	TotalPriceCents int64
	OrderDate       string // YYYY-MM-DD
	OrderPriority   string
	Clerk           string
	ShipPriority    int64
	Comment         string
}

// LineItem represents a row in the TPC-H lineitem table.
// Monetary/rate fields are stored in exact hundredths (cents / basis points * 100).
type LineItem struct {
	OrderKey           int64
	PartKey            int64
	SuppKey            int64
	LineNumber         int64
	Quantity           int64 // integer 1..50
	ExtendedPriceCents int64
	DiscountHundredths int64 // 0..10 => 0.00..0.10
	TaxHundredths      int64 // 0..8  => 0.00..0.08
	ReturnFlag         string
	LineStatus         string
	ShipDate           string // YYYY-MM-DD
	CommitDate         string // YYYY-MM-DD
	ReceiptDate        string // YYYY-MM-DD
	ShipInstruct       string
	ShipMode           string
	Comment            string
}

// DataSet holds a complete, self-consistent in-memory TPC-H dataset.
type DataSet struct {
	Config    Config
	Regions   []Region
	Nations   []Nation
	Suppliers []Supplier
	Customers []Customer
	Parts     []Part
	PartSupps []PartSupp
	Orders    []Order
	LineItems []LineItem
}

var canonicalRegions = []struct {
	key     int64
	name    string
	comment string
}{
	{0, "AFRICA", "lar deposits. blithely final packages cajole. regular waters are final requests."},
	{1, "AMERICA", "hs use ironic, even requests. s"},
	{2, "ASIA", "ges. thinly even pinto beans ca"},
	{3, "EUROPE", "ly final courts cajole furiously final excuse"},
	{4, "MIDDLE EAST", "uickly special accounts cajole carefully blithely close requests."},
}

var canonicalNations = []struct {
	key       int64
	name      string
	regionKey int64
}{
	{0, "ALGERIA", 0},
	{1, "ARGENTINA", 1},
	{2, "BRAZIL", 1},
	{3, "CANADA", 1},
	{4, "EGYPT", 4},
	{5, "ETHIOPIA", 0},
	{6, "FRANCE", 3},
	{7, "GERMANY", 3},
	{8, "INDIA", 2},
	{9, "INDONESIA", 2},
	{10, "IRAN", 4},
	{11, "IRAQ", 4},
	{12, "JAPAN", 2},
	{13, "JORDAN", 4},
	{14, "KENYA", 0},
	{15, "MOROCCO", 0},
	{16, "MOZAMBIQUE", 0},
	{17, "PERU", 1},
	{18, "CHINA", 2},
	{19, "ROMANIA", 3},
	{20, "SAUDI ARABIA", 4},
	{21, "VIETNAM", 2},
	{22, "RUSSIA", 3},
	{23, "UNITED KINGDOM", 3},
	{24, "UNITED STATES", 1},
}

var (
	mktSegments = []string{"AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"}
	priorities  = []string{"1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"}
	shipModes   = []string{"REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"}
	shipInstrs  = []string{"DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"}
	typeSyll1   = []string{"STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"}
	typeSyll2   = []string{"ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"}
	typeSyll3   = []string{"TIN", "NICKEL", "BRASS", "STEEL", "COPPER"}
	containers  = []string{
		"SM CASE", "SM BOX", "SM PACK", "SM PKG", "SM BAG", "SM JAR", "SM DRUM", "SM CAN",
		"MED BAG", "MED BOX", "MED PKG", "MED PACK", "MED CASE", "MED JAR", "MED DRUM", "MED CAN",
		"LG CASE", "LG BOX", "LG PACK", "LG PKG", "LG BAG", "LG JAR", "LG DRUM", "LG CAN",
		"WRAP CASE", "WRAP BOX", "WRAP PACK", "WRAP PKG",
	}
	partColors = []string{
		"almond", "antique", "aquamarine", "azure", "beige", "bisque", "black", "blanched",
		"blue", "blush", "brown", "burlywood", "burnished", "chartreuse", "chiffon", "chocolate",
		"coral", "cornflower", "cornsilk", "cream", "cyan", "dark", "deep", "dim", "dodger",
		"drab", "firebrick", "floral", "forest", "frosted", "gainsboro", "ghost", "goldenrod",
		"green", "grey", "honeydew", "hot", "indian", "ivory", "khaki", "lace", "lavender",
	}
)

var (
	tpchEpochStart = time.Date(1992, 1, 1, 0, 0, 0, 0, time.UTC)
	tpchCurrentDay = time.Date(1995, 6, 17, 0, 0, 0, 0, time.UTC)
	// 1992-01-01 to 1998-08-02 is 2405 days (standard TPC-H orderdate window).
	tpchOrderDays = 2405
)

func formatDate(t time.Time) string {
	return t.Format("2006-01-02")
}

// Generate deterministically builds a full 8-table TPC-H DataSet.
func Generate(cfg Config) *DataSet {
	cfg = cfg.normalized()
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))

	ds := &DataSet{
		Config:    cfg,
		Regions:   make([]Region, 0, len(canonicalRegions)),
		Nations:   make([]Nation, 0, len(canonicalNations)),
		Suppliers: make([]Supplier, 0, cfg.Suppliers),
		Customers: make([]Customer, 0, cfg.Customers),
		Parts:     make([]Part, 0, cfg.Parts),
		PartSupps: make([]PartSupp, 0, cfg.Parts*4),
		Orders:    make([]Order, 0, cfg.Orders),
		LineItems: make([]LineItem, 0, cfg.Orders*4),
	}

	// 1. Regions
	for _, r := range canonicalRegions {
		ds.Regions = append(ds.Regions, Region{
			RegionKey: r.key,
			Name:      r.name,
			Comment:   r.comment,
		})
	}

	// 2. Nations
	for _, n := range canonicalNations {
		ds.Nations = append(ds.Nations, Nation{
			NationKey: n.key,
			Name:      n.name,
			RegionKey: n.regionKey,
			Comment:   fmt.Sprintf("nation %d comment text", n.key),
		})
	}

	// 3. Suppliers: guarantee every nation has at least one supplier when Suppliers >= 25.
	for i := 1; i <= cfg.Suppliers; i++ {
		var nkey int64
		if i <= len(canonicalNations) {
			nkey = int64(i - 1)
		} else {
			nkey = int64(rng.IntN(len(canonicalNations)))
		}
		comment := fmt.Sprintf("supplier %d regular accounts cajole carefully", i)
		if i%10 == 0 {
			comment = fmt.Sprintf("regular %d Customer service Complaints noted", i)
		}
		ds.Suppliers = append(ds.Suppliers, Supplier{
			SuppKey:      int64(i),
			Name:         fmt.Sprintf("Supplier#%09d", i),
			Address:      fmt.Sprintf("%d Supplier Blvd, Suite %d", 100+i, i%50),
			NationKey:    nkey,
			Phone:        fmt.Sprintf("%02d-%03d-%03d-%04d", 10+nkey, 100+rng.IntN(900), 100+rng.IntN(900), 1000+rng.IntN(9000)),
			AcctBalCents: int64(rng.IntN(1100000)) - 100000, // -1000.00 .. +9999.99
			Comment:      comment,
		})
	}

	// 4. Customers: guarantee all 5 segments and all 25 nations are represented.
	for i := 1; i <= cfg.Customers; i++ {
		var nkey int64
		if i <= len(canonicalNations) {
			nkey = int64(i - 1)
		} else {
			nkey = int64(rng.IntN(len(canonicalNations)))
		}
		seg := mktSegments[(i-1)%len(mktSegments)]
		if i > len(mktSegments)*3 {
			seg = mktSegments[rng.IntN(len(mktSegments))]
		}
		ds.Customers = append(ds.Customers, Customer{
			CustKey:      int64(i),
			Name:         fmt.Sprintf("Customer#%09d", i),
			Address:      fmt.Sprintf("%d Customer St, Apt %d", 200+i, i%99),
			NationKey:    nkey,
			Phone:        fmt.Sprintf("%02d-%03d-%03d-%04d", 10+nkey, 100+rng.IntN(900), 100+rng.IntN(900), 1000+rng.IntN(9000)),
			AcctBalCents: int64(rng.IntN(1100000)) - 100000,
			MktSegment:   seg,
			Comment:      fmt.Sprintf("customer %d furiously regular deposits", i),
		})
	}

	// 5. Parts: ensure Q14 (PROMO%), Q16 (specific sizes & brands), Q19 (Brand#12/23/34 + containers + sizes) are well-covered.
	q19SMContainers := []string{"SM CASE", "SM BOX", "SM PACK", "SM PKG"}
	q19MEDContainers := []string{"MED BAG", "MED BOX", "MED PKG", "MED PACK"}
	q19LGContainers := []string{"LG CASE", "LG BOX", "LG PACK", "LG PKG"}
	q16Sizes := []int64{49, 14, 23, 45, 19, 3, 36, 9}

	partRetailCents := make([]int64, cfg.Parts+1)
	for i := 1; i <= cfg.Parts; i++ {
		mfgrNum := 1 + rng.IntN(5)
		brandNum := mfgrNum*10 + 1 + rng.IntN(5)
		brand := fmt.Sprintf("Brand#%d", brandNum)
		container := containers[rng.IntN(len(containers))]
		size := int64(1 + rng.IntN(50))
		s1 := typeSyll1[rng.IntN(len(typeSyll1))]
		s2 := typeSyll2[rng.IntN(len(typeSyll2))]
		s3 := typeSyll3[rng.IntN(len(typeSyll3))]

		// Bias a small fraction of parts into Q19 / Q16 / Q14 hot domains so even small SF hits all branches.
		switch i % 8 {
		case 0:
			slot := (i / 8) - 1
			switch slot % 3 {
			case 0:
				brand = "Brand#12"
				container = q19SMContainers[(slot/3)%len(q19SMContainers)]
				size = int64(1 + (slot/3)%5)
			case 1:
				brand = "Brand#23"
				container = q19MEDContainers[(slot/3)%len(q19MEDContainers)]
				size = int64(1 + (slot/3)%10)
			case 2:
				brand = "Brand#34"
				container = q19LGContainers[(slot/3)%len(q19LGContainers)]
				size = int64(1 + (slot/3)%15)
			}
		case 1:
			s1 = "PROMO"
		case 2:
			size = q16Sizes[(i/8)%len(q16Sizes)]
		}

		c1 := partColors[rng.IntN(len(partColors))]
		c2 := partColors[rng.IntN(len(partColors))]
		c3 := partColors[rng.IntN(len(partColors))]
		retailCents := int64(90000 + (i%2000)*100 + (i%100)*10 + (i % 10))
		partRetailCents[i] = retailCents

		ds.Parts = append(ds.Parts, Part{
			PartKey:          int64(i),
			Name:             fmt.Sprintf("%s %s %s", c1, c2, c3),
			Mfgr:             fmt.Sprintf("Manufacturer#%d", mfgrNum),
			Brand:            brand,
			Type:             fmt.Sprintf("%s %s %s", s1, s2, s3),
			Size:             size,
			Container:        container,
			RetailPriceCents: retailCents,
			Comment:          fmt.Sprintf("part %d comment", i),
		})
	}

	// 6. PartSupp: 4 distinct suppliers per part (TPC-H formula).
	suppsPerPart := min(4, cfg.Suppliers)
	partSuppliers := make([][]int64, cfg.Parts+1)
	for p := 1; p <= cfg.Parts; p++ {
		used := make(map[int64]struct{}, suppsPerPart)
		psList := make([]int64, 0, suppsPerPart)
		for k := 0; k < suppsPerPart; k++ {
			skey := int64((p+k*(cfg.Suppliers/4+(p-1)/max(1, cfg.Suppliers)))%cfg.Suppliers + 1)
			for {
				if _, dup := used[skey]; !dup {
					break
				}
				skey = (skey % int64(cfg.Suppliers)) + 1
			}
			used[skey] = struct{}{}
			psList = append(psList, skey)
			ds.PartSupps = append(ds.PartSupps, PartSupp{
				PartKey:         int64(p),
				SuppKey:         skey,
				AvailQty:        int64(1 + rng.IntN(9999)),
				SupplyCostCents: int64(100 + rng.IntN(99900)), // 1.00 .. 999.99
				Comment:         fmt.Sprintf("partsupp %d-%d regular", p, skey),
			})
		}
		partSuppliers[p] = psList
	}

	// 7. Orders & LineItems
	// Leave ~15% of customers with zero orders so Q13 (LEFT OUTER JOIN) has a non-empty c_count=0 bucket.
	activeCustomers := max(1, (cfg.Customers*85)/100)
	// Ensure at least one customer per nation in activeCustomers when possible.
	if cfg.Customers >= len(canonicalNations) && activeCustomers < len(canonicalNations) {
		activeCustomers = len(canonicalNations)
	}

	for ordIdx := 1; ordIdx <= cfg.Orders; ordIdx++ {
		// TPC-H sparse orderkeys: 8-bit spacing is standard, or sequential with gaps.
		// Using deterministic non-contiguous orderkeys (ordIdx*4 - 3) mimics TPC-H sparse keys.
		orderKey := int64(ordIdx*4 - 3)

		var custKey int64
		if rng.IntN(4) == 0 {
			// Mild Zipf-like skew toward first 20% of active customers.
			custKey = int64(1 + rng.IntN(max(1, activeCustomers/5)))
		} else {
			custKey = int64(1 + rng.IntN(activeCustomers))
		}

		// Spread order dates across the 1992..1998 TPC-H window, with deterministic coverage
		// of the canonical query date windows (1993-Q3, 1993-Q4, 1994, 1995-01..03, 1995-09).
		var orderDate time.Time
		switch ordIdx % 12 {
		case 0:
			// Q4 window: 1993-07-01 .. 1993-09-30
			orderDate = time.Date(1993, 7, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(90))
		case 1:
			// Q10 window: 1993-10-01 .. 1993-12-31
			orderDate = time.Date(1993, 10, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(90))
		case 2:
			// Q5 / Q6 / Q12 window: 1994-01-01 .. 1994-11-15
			orderDate = time.Date(1994, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(315))
			if activeCustomers >= 22 {
				// ASIA nations (regionKey=2): INDIA(8), INDONESIA(9), JAPAN(12), CHINA(18), VIETNAM(21) -> custKeys 9,10,13,19,22.
				asiaKeys := [5]int64{9, 10, 13, 19, 22}
				custKey = asiaKeys[(ordIdx/12)%len(asiaKeys)]
			}
		case 3:
			// Q3 window: 1995-01-15 .. 1995-03-14 (with shipdate > 1995-03-15)
			orderDate = time.Date(1995, 1, 15, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(58))
		case 4:
			// Q14 window: 1995-08-15 .. 1995-09-15 (so shipdate lands in 1995-09)
			orderDate = time.Date(1995, 8, 15, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(30))
		case 5:
			// Q7 window: 1995-01-15 .. 1996-09-15 (FRANCE <-> GERMANY cross-border)
			orderDate = time.Date(1995, 1, 15, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(600))
			if activeCustomers >= 8 {
				if (ordIdx/12)%2 == 0 {
					custKey = 7 // FRANCE (nation 6)
				} else {
					custKey = 8 // GERMANY (nation 7)
				}
			}
		default:
			orderDate = tpchEpochStart.AddDate(0, 0, rng.IntN(tpchOrderDays))
		}

		numLines := 1 + rng.IntN(7)
		if ordIdx%15 == 0 {
			// Ensure some large-volume orders for Q18 (SUM(l_quantity) > 120).
			numLines = 5 + rng.IntN(3)
		}

		var totalCents int64
		allOpen := true
		allFinal := true

		for ln := 1; ln <= numLines; ln++ {
			partKey := int64(1 + rng.IntN(cfg.Parts))
			psList := partSuppliers[partKey]
			suppKey := psList[rng.IntN(len(psList))]
			if ordIdx%12 == 2 && ln == 1 && activeCustomers >= 22 && cfg.Suppliers >= 22 {
				// Match supplier nation with ASIA customer nation for Q5.
				suppKey = custKey
			} else if ordIdx%12 == 5 && ln == 1 && cfg.Suppliers >= 8 {
				if custKey == 7 {
					suppKey = 8 // GERMANY supplier for FRANCE customer
				} else if custKey == 8 {
					suppKey = 7 // FRANCE supplier for GERMANY customer
				}
			}

			qty := int64(1 + rng.IntN(50))
			if ordIdx%15 == 0 {
				qty = int64(25 + rng.IntN(26)) // 25..50
			}
			extPriceCents := qty * partRetailCents[partKey]
			discount := int64(rng.IntN(11)) // 0..10 (0.00..0.10)
			tax := int64(rng.IntN(9))       // 0..8  (0.00..0.08)

			// ShipDate: orderDate + 1..90 days
			shipDelta := 1 + rng.IntN(90)
			if ordIdx%12 == 3 {
				// Push shipDate past 1995-03-15 for Q3.
				shipDelta = 40 + rng.IntN(60)
			} else if ordIdx%12 == 4 {
				// Keep shipDate inside 1995-09-01..1995-09-28 for Q14.
				shipDelta = 15 + rng.IntN(12)
			}
			shipDate := orderDate.AddDate(0, 0, shipDelta)
			commitDate := orderDate.AddDate(0, 0, 30+rng.IntN(61))
			receiptDate := shipDate.AddDate(0, 0, 1+rng.IntN(30))

			var retFlag string
			if !receiptDate.After(tpchCurrentDay) {
				if rng.IntN(2) == 0 {
					retFlag = "R"
				} else {
					retFlag = "A"
				}
			} else {
				retFlag = "N"
			}

			var lineStatus string
			if shipDate.After(tpchCurrentDay) {
				lineStatus = "O"
				allFinal = false
			} else {
				lineStatus = "F"
				allOpen = false
			}

			shipMode := shipModes[rng.IntN(len(shipModes))]
			shipInstr := shipInstrs[rng.IntN(len(shipInstrs))]

			// Deterministically cover all 3 Q19 disjunctive OR branches even at small SF.
			if ordIdx%12 == 6 && ln == 1 && cfg.Parts >= 24 {
				branch := (ordIdx / 12) % 3
				partKey = int64((branch + 1) * 8) // 8 (Brand#12), 16 (Brand#23), 24 (Brand#34)
				psList = partSuppliers[partKey]
				suppKey = psList[rng.IntN(len(psList))]
				switch branch {
				case 0:
					qty = int64(1 + rng.IntN(11)) // 1..11
				case 1:
					qty = int64(10 + rng.IntN(11)) // 10..20
				case 2:
					qty = int64(20 + rng.IntN(11)) // 20..30
				}
				extPriceCents = qty * partRetailCents[partKey]
				if (ordIdx/12)%2 == 0 {
					shipMode = "AIR"
				} else {
					shipMode = "REG AIR"
				}
				shipInstr = "DELIVER IN PERSON"
			}

			// Exact rounded line total in cents:
			// extPriceCents * (100 - discount) * (100 + tax) / 10000
			lineTotal := (extPriceCents*(100-discount)*(100+tax) + 5000) / 10000
			totalCents += lineTotal

			ds.LineItems = append(ds.LineItems, LineItem{
				OrderKey:           orderKey,
				PartKey:            partKey,
				SuppKey:            suppKey,
				LineNumber:         int64(ln),
				Quantity:           qty,
				ExtendedPriceCents: extPriceCents,
				DiscountHundredths: discount,
				TaxHundredths:      tax,
				ReturnFlag:         retFlag,
				LineStatus:         lineStatus,
				ShipDate:           formatDate(shipDate),
				CommitDate:         formatDate(commitDate),
				ReceiptDate:        formatDate(receiptDate),
				ShipInstruct:       shipInstr,
				ShipMode:           shipMode,
				Comment:            fmt.Sprintf("lineitem %d-%d comment", orderKey, ln),
			})
		}

		orderStatus := "P"
		if allOpen {
			orderStatus = "O"
		} else if allFinal {
			orderStatus = "F"
		}

		comment := fmt.Sprintf("order %d regular blithely ironic", orderKey)
		if ordIdx%7 == 0 {
			comment = fmt.Sprintf("order %d special pending requests noted", orderKey)
		}

		ds.Orders = append(ds.Orders, Order{
			OrderKey:        orderKey,
			CustKey:         custKey,
			OrderStatus:     orderStatus,
			TotalPriceCents: totalCents,
			OrderDate:       formatDate(orderDate),
			OrderPriority:   priorities[rng.IntN(len(priorities))],
			Clerk:           fmt.Sprintf("Clerk#%09d", 1+rng.IntN(1000)),
			ShipPriority:    int64(rng.IntN(4)),
			Comment:         comment,
		})
	}

	return ds
}

// CreateTables creates the 8 TPC-H tables without secondary indexes.
func CreateTables(ctx context.Context, db *stdsql.DB) error {
	for _, stmt := range TableDDL() {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("create table: %w", err)
		}
	}
	return nil
}

// CreateIndexes creates all secondary exact indexes on the 8 TPC-H tables.
func CreateIndexes(ctx context.Context, db *stdsql.DB) error {
	for _, stmt := range IndexDDL() {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("create index (%s): %w", stmt, err)
		}
	}
	return nil
}

// Load inserts the entire DataSet into db using multi-row batch INSERTs.
// Tables must already exist (via CreateTables).
func Load(ctx context.Context, db *stdsql.DB, ds *DataSet) error {
	if ds == nil {
		return nil
	}
	batch := ds.Config.BatchSize
	if batch <= 0 {
		batch = 64
	}

	if err := loadBatch(ctx, db, "region",
		"(r_regionkey, r_name, r_comment)",
		len(ds.Regions), batch, func(b *strings.Builder, i int) {
			r := ds.Regions[i]
			b.WriteByte('(')
			writeInt64(b, r.RegionKey)
			b.WriteString(", ")
			writeSQLString(b, r.Name)
			b.WriteString(", ")
			writeSQLString(b, r.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "nation",
		"(n_nationkey, n_name, n_regionkey, n_comment)",
		len(ds.Nations), batch, func(b *strings.Builder, i int) {
			n := ds.Nations[i]
			b.WriteByte('(')
			writeInt64(b, n.NationKey)
			b.WriteString(", ")
			writeSQLString(b, n.Name)
			b.WriteString(", ")
			writeInt64(b, n.RegionKey)
			b.WriteString(", ")
			writeSQLString(b, n.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "supplier",
		"(s_suppkey, s_name, s_address, s_nationkey, s_phone, s_acctbal, s_comment)",
		len(ds.Suppliers), batch, func(b *strings.Builder, i int) {
			s := ds.Suppliers[i]
			b.WriteByte('(')
			writeInt64(b, s.SuppKey)
			b.WriteString(", ")
			writeSQLString(b, s.Name)
			b.WriteString(", ")
			writeSQLString(b, s.Address)
			b.WriteString(", ")
			writeInt64(b, s.NationKey)
			b.WriteString(", ")
			writeSQLString(b, s.Phone)
			b.WriteString(", ")
			writeCents(b, s.AcctBalCents)
			b.WriteString(", ")
			writeSQLString(b, s.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "customer",
		"(c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_mktsegment, c_comment)",
		len(ds.Customers), batch, func(b *strings.Builder, i int) {
			c := ds.Customers[i]
			b.WriteByte('(')
			writeInt64(b, c.CustKey)
			b.WriteString(", ")
			writeSQLString(b, c.Name)
			b.WriteString(", ")
			writeSQLString(b, c.Address)
			b.WriteString(", ")
			writeInt64(b, c.NationKey)
			b.WriteString(", ")
			writeSQLString(b, c.Phone)
			b.WriteString(", ")
			writeCents(b, c.AcctBalCents)
			b.WriteString(", ")
			writeSQLString(b, c.MktSegment)
			b.WriteString(", ")
			writeSQLString(b, c.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "part",
		"(p_partkey, p_name, p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment)",
		len(ds.Parts), batch, func(b *strings.Builder, i int) {
			p := ds.Parts[i]
			b.WriteByte('(')
			writeInt64(b, p.PartKey)
			b.WriteString(", ")
			writeSQLString(b, p.Name)
			b.WriteString(", ")
			writeSQLString(b, p.Mfgr)
			b.WriteString(", ")
			writeSQLString(b, p.Brand)
			b.WriteString(", ")
			writeSQLString(b, p.Type)
			b.WriteString(", ")
			writeInt64(b, p.Size)
			b.WriteString(", ")
			writeSQLString(b, p.Container)
			b.WriteString(", ")
			writeCents(b, p.RetailPriceCents)
			b.WriteString(", ")
			writeSQLString(b, p.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "partsupp",
		"(ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment)",
		len(ds.PartSupps), batch, func(b *strings.Builder, i int) {
			ps := ds.PartSupps[i]
			b.WriteByte('(')
			writeInt64(b, ps.PartKey)
			b.WriteString(", ")
			writeInt64(b, ps.SuppKey)
			b.WriteString(", ")
			writeInt64(b, ps.AvailQty)
			b.WriteString(", ")
			writeCents(b, ps.SupplyCostCents)
			b.WriteString(", ")
			writeSQLString(b, ps.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "orders",
		"(o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment)",
		len(ds.Orders), batch, func(b *strings.Builder, i int) {
			o := ds.Orders[i]
			b.WriteByte('(')
			writeInt64(b, o.OrderKey)
			b.WriteString(", ")
			writeInt64(b, o.CustKey)
			b.WriteString(", ")
			writeSQLString(b, o.OrderStatus)
			b.WriteString(", ")
			writeCents(b, o.TotalPriceCents)
			b.WriteString(", ")
			writeSQLString(b, o.OrderDate)
			b.WriteString(", ")
			writeSQLString(b, o.OrderPriority)
			b.WriteString(", ")
			writeSQLString(b, o.Clerk)
			b.WriteString(", ")
			writeInt64(b, o.ShipPriority)
			b.WriteString(", ")
			writeSQLString(b, o.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	if err := loadBatch(ctx, db, "lineitem",
		"(l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment)",
		len(ds.LineItems), batch, func(b *strings.Builder, i int) {
			l := ds.LineItems[i]
			b.WriteByte('(')
			writeInt64(b, l.OrderKey)
			b.WriteString(", ")
			writeInt64(b, l.PartKey)
			b.WriteString(", ")
			writeInt64(b, l.SuppKey)
			b.WriteString(", ")
			writeInt64(b, l.LineNumber)
			b.WriteString(", ")
			writeInt64(b, l.Quantity)
			b.WriteString(", ")
			writeCents(b, l.ExtendedPriceCents)
			b.WriteString(", ")
			writeCents(b, l.DiscountHundredths)
			b.WriteString(", ")
			writeCents(b, l.TaxHundredths)
			b.WriteString(", ")
			writeSQLString(b, l.ReturnFlag)
			b.WriteString(", ")
			writeSQLString(b, l.LineStatus)
			b.WriteString(", ")
			writeSQLString(b, l.ShipDate)
			b.WriteString(", ")
			writeSQLString(b, l.CommitDate)
			b.WriteString(", ")
			writeSQLString(b, l.ReceiptDate)
			b.WriteString(", ")
			writeSQLString(b, l.ShipInstruct)
			b.WriteString(", ")
			writeSQLString(b, l.ShipMode)
			b.WriteString(", ")
			writeSQLString(b, l.Comment)
			b.WriteByte(')')
		}); err != nil {
		return err
	}

	return nil
}

func loadBatch(
	ctx context.Context,
	db *stdsql.DB,
	table string,
	cols string,
	total int,
	batchSize int,
	writeRow func(*strings.Builder, int),
) error {
	var b strings.Builder
	for start := 0; start < total; start += batchSize {
		end := min(start+batchSize, total)
		b.Reset()
		b.WriteString("INSERT INTO ")
		b.WriteString(table)
		b.WriteByte(' ')
		b.WriteString(cols)
		b.WriteString(" VALUES ")
		for i := start; i < end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			writeRow(&b, i)
		}
		if _, err := db.ExecContext(ctx, b.String()); err != nil {
			return fmt.Errorf("insert %s [%d:%d]: %w", table, start, end, err)
		}
	}
	return nil
}

func writeInt64(b *strings.Builder, v int64) {
	b.WriteString(strconv.FormatInt(v, 10))
}

func writeCents(b *strings.Builder, cents int64) {
	if cents < 0 {
		b.WriteByte('-')
		cents = -cents
	}
	whole := cents / 100
	frac := cents % 100
	b.WriteString(strconv.FormatInt(whole, 10))
	b.WriteByte('.')
	if frac < 10 {
		b.WriteByte('0')
	}
	b.WriteString(strconv.FormatInt(frac, 10))
}

func writeSQLString(b *strings.Builder, s string) {
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			b.WriteString("''")
		} else {
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('\'')
}
