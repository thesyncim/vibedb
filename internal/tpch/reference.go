package tpch

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func ratZero() *big.Rat {
	return new(big.Rat)
}

func ratInt(v int64) *big.Rat {
	return big.NewRat(v, 1)
}

func ratCents(cents int64) *big.Rat {
	return big.NewRat(cents, 100)
}

func ratOneMinusDisc(discHundredths int64) *big.Rat {
	return big.NewRat(100-discHundredths, 100)
}

func ratOnePlusTax(taxHundredths int64) *big.Rat {
	return big.NewRat(100+taxHundredths, 100)
}

func ratDiscPrice(l LineItem) *big.Rat {
	var out big.Rat
	out.Mul(ratCents(l.ExtendedPriceCents), ratOneMinusDisc(l.DiscountHundredths))
	return &out
}

func ratCharge(l LineItem) *big.Rat {
	var out big.Rat
	out.Mul(ratDiscPrice(l), ratOnePlusTax(l.TaxHundredths))
	return &out
}

func ratAdd(dst, src *big.Rat) {
	dst.Add(dst, src)
}

func ratSupplyValue(ps PartSupp) *big.Rat {
	var out big.Rat
	out.Mul(ratCents(ps.SupplyCostCents), ratInt(ps.AvailQty))
	return &out
}

func likeContainsPair(s, a, b string) bool {
	idx := strings.Index(s, a)
	if idx < 0 {
		return false
	}
	return strings.Contains(s[idx+len(a):], b)
}

func refQ01(ds *DataSet) [][]any {
	type key struct {
		retFlag string
		status  string
	}
	type agg struct {
		sumQty       *big.Rat
		sumBasePrice *big.Rat
		sumDiscPrice *big.Rat
		sumCharge    *big.Rat
		sumDisc      *big.Rat
		count        int64
	}
	groups := make(map[key]*agg)
	for _, l := range ds.LineItems {
		if l.ShipDate > "1998-09-02" {
			continue
		}
		k := key{l.ReturnFlag, l.LineStatus}
		g := groups[k]
		if g == nil {
			g = &agg{
				sumQty:       ratZero(),
				sumBasePrice: ratZero(),
				sumDiscPrice: ratZero(),
				sumCharge:    ratZero(),
				sumDisc:      ratZero(),
			}
			groups[k] = g
		}
		ratAdd(g.sumQty, ratInt(l.Quantity))
		ratAdd(g.sumBasePrice, ratCents(l.ExtendedPriceCents))
		ratAdd(g.sumDiscPrice, ratDiscPrice(l))
		ratAdd(g.sumCharge, ratCharge(l))
		ratAdd(g.sumDisc, ratCents(l.DiscountHundredths))
		g.count++
	}
	keys := make([]key, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].retFlag != keys[j].retFlag {
			return keys[i].retFlag < keys[j].retFlag
		}
		return keys[i].status < keys[j].status
	})
	rows := make([][]any, 0, len(keys))
	for _, k := range keys {
		g := groups[k]
		cntRat := ratInt(g.count)
		avgQty := new(big.Rat).Quo(g.sumQty, cntRat)
		avgPrice := new(big.Rat).Quo(g.sumBasePrice, cntRat)
		avgDisc := new(big.Rat).Quo(g.sumDisc, cntRat)
		rows = append(rows, []any{
			k.retFlag,
			k.status,
			g.sumQty,
			g.sumBasePrice,
			g.sumDiscPrice,
			g.sumCharge,
			avgQty,
			avgPrice,
			avgDisc,
			g.count,
		})
	}
	return rows
}

func refQ03(ds *DataSet) [][]any {
	custBuilding := make(map[int64]struct{})
	for _, c := range ds.Customers {
		if c.MktSegment == "BUILDING" {
			custBuilding[c.CustKey] = struct{}{}
		}
	}
	orders := make(map[int64]Order)
	for _, o := range ds.Orders {
		if o.OrderDate >= "1995-03-15" {
			continue
		}
		if _, ok := custBuilding[o.CustKey]; ok {
			orders[o.OrderKey] = o
		}
	}
	type item struct {
		orderKey     int64
		revenue      *big.Rat
		orderDate    string
		shipPriority int64
	}
	groups := make(map[int64]*item)
	for _, l := range ds.LineItems {
		if l.ShipDate <= "1995-03-15" {
			continue
		}
		o, ok := orders[l.OrderKey]
		if !ok {
			continue
		}
		it := groups[l.OrderKey]
		if it == nil {
			it = &item{
				orderKey:     l.OrderKey,
				revenue:      ratZero(),
				orderDate:    o.OrderDate,
				shipPriority: o.ShipPriority,
			}
			groups[l.OrderKey] = it
		}
		ratAdd(it.revenue, ratDiscPrice(l))
	}
	list := make([]*item, 0, len(groups))
	for _, it := range groups {
		list = append(list, it)
	}
	sort.Slice(list, func(i, j int) bool {
		if cmp := list[i].revenue.Cmp(list[j].revenue); cmp != 0 {
			return cmp > 0
		}
		if list[i].orderDate != list[j].orderDate {
			return list[i].orderDate < list[j].orderDate
		}
		return list[i].orderKey < list[j].orderKey
	})
	if len(list) > 10 {
		list = list[:10]
	}
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		rows = append(rows, []any{it.orderKey, it.revenue, it.orderDate, it.shipPriority})
	}
	return rows
}

func refQ04(ds *DataSet) [][]any {
	lateOrders := make(map[int64]struct{})
	for _, l := range ds.LineItems {
		if l.CommitDate < l.ReceiptDate {
			lateOrders[l.OrderKey] = struct{}{}
		}
	}
	var counts bytemap.Table[int64]
	for _, o := range ds.Orders {
		if o.OrderDate < "1993-07-01" || o.OrderDate >= "1993-10-01" {
			continue
		}
		if _, ok := lateOrders[o.OrderKey]; ok {
			if p, found := counts.GetPtrString(o.OrderPriority); found {
				*p++
			} else {
				counts.PutString(o.OrderPriority, 1)
			}
		}
	}
	type item struct {
		key   []byte
		count int64
	}
	items := make([]item, 0, counts.Len())
	counts.Iterate(func(k []byte, v int64) bool {
		items = append(items, item{key: k, count: v})
		return true
	})
	slices.SortFunc(items, func(a, b item) int {
		return bytes.Compare(a.key, b.key)
	})
	rows := make([][]any, 0, len(items))
	for _, it := range items {
		rows = append(rows, []any{string(it.key), it.count})
	}
	return rows
}

func refQ05(ds *DataSet) [][]any {
	asiaRegion := int64(-1)
	for _, r := range ds.Regions {
		if r.Name == "ASIA" {
			asiaRegion = r.RegionKey
			break
		}
	}
	asiaNations := make(map[int64]string)
	for _, n := range ds.Nations {
		if n.RegionKey == asiaRegion {
			asiaNations[n.NationKey] = n.Name
		}
	}
	suppNation := make(map[int64]int64)
	for _, s := range ds.Suppliers {
		if _, ok := asiaNations[s.NationKey]; ok {
			suppNation[s.SuppKey] = s.NationKey
		}
	}
	custNation := make(map[int64]int64)
	for _, c := range ds.Customers {
		if _, ok := asiaNations[c.NationKey]; ok {
			custNation[c.CustKey] = c.NationKey
		}
	}
	orderCustNation := make(map[int64]int64)
	for _, o := range ds.Orders {
		if o.OrderDate < "1994-01-01" || o.OrderDate >= "1995-01-01" {
			continue
		}
		if nk, ok := custNation[o.CustKey]; ok {
			orderCustNation[o.OrderKey] = nk
		}
	}
	var revByNationIdx bytemap.Table[uint32]
	var revByNation []big.Rat
	for _, l := range ds.LineItems {
		cnk, ok := orderCustNation[l.OrderKey]
		if !ok {
			continue
		}
		snk, ok := suppNation[l.SuppKey]
		if !ok || snk != cnk {
			continue
		}
		nname := asiaNations[snk]
		idx, found := revByNationIdx.GetString(nname)
		if !found {
			idx = uint32(len(revByNation))
			revByNation = append(revByNation, big.Rat{})
			revByNationIdx.PutString(nname, idx)
		}
		ratAdd(&revByNation[idx], ratDiscPrice(l))
	}
	type item struct {
		name []byte
		idx  uint32
	}
	list := make([]item, 0, revByNationIdx.Len())
	revByNationIdx.Iterate(func(k []byte, idx uint32) bool {
		list = append(list, item{name: k, idx: idx})
		return true
	})
	sort.Slice(list, func(i, j int) bool {
		if cmp := revByNation[list[i].idx].Cmp(&revByNation[list[j].idx]); cmp != 0 {
			return cmp > 0
		}
		return bytes.Compare(list[i].name, list[j].name) < 0
	})
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		rows = append(rows, []any{string(it.name), new(big.Rat).Set(&revByNation[it.idx])})
	}
	return rows
}

func refQ06(ds *DataSet) [][]any {
	sum := ratZero()
	for _, l := range ds.LineItems {
		if l.ShipDate < "1994-01-01" || l.ShipDate >= "1995-01-01" {
			continue
		}
		if l.DiscountHundredths < 5 || l.DiscountHundredths > 7 {
			continue
		}
		if l.Quantity >= 24 {
			continue
		}
		var prod big.Rat
		prod.Mul(ratCents(l.ExtendedPriceCents), ratCents(l.DiscountHundredths))
		ratAdd(sum, &prod)
	}
	return [][]any{{sum}}
}

func refQ07(ds *DataSet) [][]any {
	nationName := make(map[int64]string, len(ds.Nations))
	for _, n := range ds.Nations {
		nationName[n.NationKey] = n.Name
	}
	suppNation := make(map[int64]string, len(ds.Suppliers))
	for _, s := range ds.Suppliers {
		suppNation[s.SuppKey] = nationName[s.NationKey]
	}
	custNation := make(map[int64]string, len(ds.Customers))
	for _, c := range ds.Customers {
		custNation[c.CustKey] = nationName[c.NationKey]
	}
	orderCustNation := make(map[int64]string, len(ds.Orders))
	for _, o := range ds.Orders {
		orderCustNation[o.OrderKey] = custNation[o.CustKey]
	}
	type key struct {
		suppNation string
		custNation string
		year       string
	}
	groups := make(map[key]*big.Rat)
	for _, l := range ds.LineItems {
		if l.ShipDate < "1995-01-01" || l.ShipDate > "1996-12-31" {
			continue
		}
		sn := suppNation[l.SuppKey]
		cn := orderCustNation[l.OrderKey]
		if !((sn == "FRANCE" && cn == "GERMANY") || (sn == "GERMANY" && cn == "FRANCE")) {
			continue
		}
		k := key{sn, cn, l.ShipDate[:4]}
		if groups[k] == nil {
			groups[k] = ratZero()
		}
		ratAdd(groups[k], ratDiscPrice(l))
	}
	keys := make([]key, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].suppNation != keys[j].suppNation {
			return keys[i].suppNation < keys[j].suppNation
		}
		if keys[i].custNation != keys[j].custNation {
			return keys[i].custNation < keys[j].custNation
		}
		return keys[i].year < keys[j].year
	})
	rows := make([][]any, 0, len(keys))
	for _, k := range keys {
		rows = append(rows, []any{k.suppNation, k.custNation, k.year, groups[k]})
	}
	return rows
}

func refQ10(ds *DataSet) [][]any {
	nationName := make(map[int64]string, len(ds.Nations))
	for _, n := range ds.Nations {
		nationName[n.NationKey] = n.Name
	}
	custByKey := make(map[int64]Customer, len(ds.Customers))
	for _, c := range ds.Customers {
		custByKey[c.CustKey] = c
	}
	orderCust := make(map[int64]int64)
	for _, o := range ds.Orders {
		if o.OrderDate >= "1993-10-01" && o.OrderDate < "1994-01-01" {
			orderCust[o.OrderKey] = o.CustKey
		}
	}
	revByCust := make(map[int64]*big.Rat)
	for _, l := range ds.LineItems {
		if l.ReturnFlag != "R" {
			continue
		}
		ck, ok := orderCust[l.OrderKey]
		if !ok {
			continue
		}
		c, ok := custByKey[ck]
		if !ok {
			continue
		}
		if _, ok := nationName[c.NationKey]; !ok {
			continue
		}
		if revByCust[ck] == nil {
			revByCust[ck] = ratZero()
		}
		ratAdd(revByCust[ck], ratDiscPrice(l))
	}
	type item struct {
		cust Customer
		rev  *big.Rat
	}
	list := make([]item, 0, len(revByCust))
	for ck, rev := range revByCust {
		list = append(list, item{custByKey[ck], rev})
	}
	sort.Slice(list, func(i, j int) bool {
		if cmp := list[i].rev.Cmp(list[j].rev); cmp != 0 {
			return cmp > 0
		}
		return list[i].cust.CustKey < list[j].cust.CustKey
	})
	if len(list) > 20 {
		list = list[:20]
	}
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		c := it.cust
		rows = append(rows, []any{
			c.CustKey,
			c.Name,
			it.rev,
			ratCents(c.AcctBalCents),
			nationName[c.NationKey],
			c.Address,
			c.Phone,
			c.Comment,
		})
	}
	return rows
}

func refQ11(ds *DataSet) [][]any {
	germanyKey := int64(-1)
	for _, n := range ds.Nations {
		if n.Name == "GERMANY" {
			germanyKey = n.NationKey
			break
		}
	}
	germanySupps := make(map[int64]struct{})
	for _, s := range ds.Suppliers {
		if s.NationKey == germanyKey {
			germanySupps[s.SuppKey] = struct{}{}
		}
	}
	totalVal := ratZero()
	byPart := make(map[int64]*big.Rat)
	for _, ps := range ds.PartSupps {
		if _, ok := germanySupps[ps.SuppKey]; !ok {
			continue
		}
		v := ratSupplyValue(ps)
		ratAdd(totalVal, v)
		if byPart[ps.PartKey] == nil {
			byPart[ps.PartKey] = ratZero()
		}
		ratAdd(byPart[ps.PartKey], v)
	}
	threshold := new(big.Rat).Mul(totalVal, big.NewRat(2, 100))
	type item struct {
		partKey int64
		val     *big.Rat
	}
	list := make([]item, 0, len(byPart))
	for pk, v := range byPart {
		if v.Cmp(threshold) > 0 {
			list = append(list, item{pk, v})
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if cmp := list[i].val.Cmp(list[j].val); cmp != 0 {
			return cmp > 0
		}
		return list[i].partKey < list[j].partKey
	})
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		rows = append(rows, []any{it.partKey, it.val})
	}
	return rows
}

func refQ12(ds *DataSet) [][]any {
	orderPrio := make(map[int64]string, len(ds.Orders))
	for _, o := range ds.Orders {
		orderPrio[o.OrderKey] = o.OrderPriority
	}
	type counts struct {
		high int64
		low  int64
	}
	var groupIdx bytemap.Table[uint32]
	var groups []counts
	for _, l := range ds.LineItems {
		if l.ShipMode != "MAIL" && l.ShipMode != "SHIP" {
			continue
		}
		if !(l.CommitDate < l.ReceiptDate && l.ShipDate < l.CommitDate) {
			continue
		}
		if l.ReceiptDate < "1994-01-01" || l.ReceiptDate >= "1995-01-01" {
			continue
		}
		prio, ok := orderPrio[l.OrderKey]
		if !ok {
			continue
		}
		idx, found := groupIdx.GetString(l.ShipMode)
		if !found {
			idx = uint32(len(groups))
			groups = append(groups, counts{})
			groupIdx.PutString(l.ShipMode, idx)
		}
		g := &groups[idx]
		if prio == "1-URGENT" || prio == "2-HIGH" {
			g.high++
		} else {
			g.low++
		}
	}
	type item struct {
		key []byte
		idx uint32
	}
	items := make([]item, 0, groupIdx.Len())
	groupIdx.Iterate(func(k []byte, idx uint32) bool {
		items = append(items, item{key: k, idx: idx})
		return true
	})
	slices.SortFunc(items, func(a, b item) int {
		return bytes.Compare(a.key, b.key)
	})
	rows := make([][]any, 0, len(items))
	for _, it := range items {
		g := groups[it.idx]
		rows = append(rows, []any{string(it.key), g.high, g.low})
	}
	return rows
}

func refQ13(ds *DataSet) [][]any {
	orderCountByCust := make(map[int64]int64, len(ds.Customers))
	for _, c := range ds.Customers {
		orderCountByCust[c.CustKey] = 0
	}
	for _, o := range ds.Orders {
		if likeContainsPair(o.Comment, "special", "requests") {
			continue
		}
		if _, ok := orderCountByCust[o.CustKey]; ok {
			orderCountByCust[o.CustKey]++
		}
	}
	dist := make(map[int64]int64)
	for _, cnt := range orderCountByCust {
		dist[cnt]++
	}
	type item struct {
		cCount   int64
		custDist int64
	}
	list := make([]item, 0, len(dist))
	for k, v := range dist {
		list = append(list, item{k, v})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].custDist != list[j].custDist {
			return list[i].custDist > list[j].custDist
		}
		return list[i].cCount > list[j].cCount
	})
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		rows = append(rows, []any{it.cCount, it.custDist})
	}
	return rows
}

func refQ14(ds *DataSet) [][]any {
	partType := make(map[int64]string, len(ds.Parts))
	for _, p := range ds.Parts {
		partType[p.PartKey] = p.Type
	}
	promoSum := ratZero()
	totalSum := ratZero()
	for _, l := range ds.LineItems {
		if l.ShipDate < "1995-09-01" || l.ShipDate >= "1995-10-01" {
			continue
		}
		pt, ok := partType[l.PartKey]
		if !ok {
			continue
		}
		dp := ratDiscPrice(l)
		ratAdd(totalSum, dp)
		if strings.HasPrefix(pt, "PROMO") {
			ratAdd(promoSum, dp)
		}
	}
	if totalSum.Sign() == 0 {
		return [][]any{{nil}}
	}
	num := new(big.Rat).Mul(ratInt(100), promoSum)
	ratio := new(big.Rat).Quo(num, totalSum)
	return [][]any{{ratio}}
}

func refQ16(ds *DataSet) [][]any {
	eligibleSupps := make(map[int64]struct{}, len(ds.Suppliers))
	for _, s := range ds.Suppliers {
		if !likeContainsPair(s.Comment, "Customer", "Complaints") {
			eligibleSupps[s.SuppKey] = struct{}{}
		}
	}
	allowedSizes := map[int64]struct{}{
		49: {}, 14: {}, 23: {}, 45: {}, 19: {}, 3: {}, 36: {}, 9: {},
	}
	eligibleParts := make(map[int64]Part)
	for _, p := range ds.Parts {
		if p.Brand == "Brand#45" {
			continue
		}
		if strings.HasPrefix(p.Type, "MEDIUM POLISHED") {
			continue
		}
		if _, ok := allowedSizes[p.Size]; !ok {
			continue
		}
		eligibleParts[p.PartKey] = p
	}
	type key struct {
		brand string
		ptype string
		size  int64
	}
	groups := make(map[key]map[int64]struct{})
	for _, ps := range ds.PartSupps {
		if _, ok := eligibleSupps[ps.SuppKey]; !ok {
			continue
		}
		p, ok := eligibleParts[ps.PartKey]
		if !ok {
			continue
		}
		k := key{p.Brand, p.Type, p.Size}
		if groups[k] == nil {
			groups[k] = make(map[int64]struct{})
		}
		groups[k][ps.SuppKey] = struct{}{}
	}
	type item struct {
		k   key
		cnt int64
	}
	list := make([]item, 0, len(groups))
	for k, set := range groups {
		list = append(list, item{k, int64(len(set))})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].cnt != list[j].cnt {
			return list[i].cnt > list[j].cnt
		}
		if list[i].k.brand != list[j].k.brand {
			return list[i].k.brand < list[j].k.brand
		}
		if list[i].k.ptype != list[j].k.ptype {
			return list[i].k.ptype < list[j].k.ptype
		}
		return list[i].k.size < list[j].k.size
	})
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		rows = append(rows, []any{it.k.brand, it.k.ptype, it.k.size, it.cnt})
	}
	return rows
}

func refQ18(ds *DataSet) [][]any {
	qtyByOrder := make(map[int64]int64)
	for _, l := range ds.LineItems {
		qtyByOrder[l.OrderKey] += l.Quantity
	}
	custByKey := make(map[int64]Customer, len(ds.Customers))
	for _, c := range ds.Customers {
		custByKey[c.CustKey] = c
	}
	type item struct {
		cName      string
		cCustKey   int64
		oOrderKey  int64
		oOrderDate string
		oTotal     *big.Rat
		sumQty     *big.Rat
	}
	list := make([]item, 0)
	for _, o := range ds.Orders {
		q := qtyByOrder[o.OrderKey]
		if q <= 120 {
			continue
		}
		c, ok := custByKey[o.CustKey]
		if !ok {
			continue
		}
		list = append(list, item{
			cName:      c.Name,
			cCustKey:   c.CustKey,
			oOrderKey:  o.OrderKey,
			oOrderDate: o.OrderDate,
			oTotal:     ratCents(o.TotalPriceCents),
			sumQty:     ratInt(q),
		})
	}
	sort.Slice(list, func(i, j int) bool {
		if cmp := list[i].oTotal.Cmp(list[j].oTotal); cmp != 0 {
			return cmp > 0
		}
		if list[i].oOrderDate != list[j].oOrderDate {
			return list[i].oOrderDate < list[j].oOrderDate
		}
		return list[i].oOrderKey < list[j].oOrderKey
	})
	if len(list) > 100 {
		list = list[:100]
	}
	rows := make([][]any, 0, len(list))
	for _, it := range list {
		rows = append(rows, []any{
			it.cName,
			it.cCustKey,
			it.oOrderKey,
			it.oOrderDate,
			it.oTotal,
			it.sumQty,
		})
	}
	return rows
}

func refQ19(ds *DataSet) [][]any {
	partByKey := make(map[int64]Part, len(ds.Parts))
	for _, p := range ds.Parts {
		partByKey[p.PartKey] = p
	}
	smContainers := []string{"SM CASE", "SM BOX", "SM PACK", "SM PKG"}
	medContainers := []string{"MED BAG", "MED BOX", "MED PKG", "MED PACK"}
	lgContainers := []string{"LG CASE", "LG BOX", "LG PACK", "LG PKG"}
	sum := ratZero()
	for _, l := range ds.LineItems {
		if l.ShipInstruct != "DELIVER IN PERSON" {
			continue
		}
		if l.ShipMode != "AIR" && l.ShipMode != "REG AIR" {
			continue
		}
		p, ok := partByKey[l.PartKey]
		if !ok {
			continue
		}
		match1 := p.Brand == "Brand#12" &&
			slices.Contains(smContainers, p.Container) &&
			l.Quantity >= 1 && l.Quantity <= 11 &&
			p.Size >= 1 && p.Size <= 5
		match2 := p.Brand == "Brand#23" &&
			slices.Contains(medContainers, p.Container) &&
			l.Quantity >= 10 && l.Quantity <= 20 &&
			p.Size >= 1 && p.Size <= 10
		match3 := p.Brand == "Brand#34" &&
			slices.Contains(lgContainers, p.Container) &&
			l.Quantity >= 20 && l.Quantity <= 30 &&
			p.Size >= 1 && p.Size <= 15
		if match1 || match2 || match3 {
			ratAdd(sum, ratDiscPrice(l))
		}
	}
	return [][]any{{sum}}
}

// ExecuteQuery runs q.SQL against db and returns all scanned rows.
func ExecuteQuery(ctx context.Context, db *stdsql.DB, q QuerySpec) ([][]any, error) {
	rows, err := db.QueryContext(ctx, q.SQL)
	if err != nil {
		return nil, fmt.Errorf("%s (%s): query failed: %w", q.ID, q.Name, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("%s (%s): columns: %w", q.ID, q.Name, err)
	}
	if len(cols) != len(q.Columns) {
		return nil, fmt.Errorf("%s (%s): column count mismatch: got %d (%v), want %d",
			q.ID, q.Name, len(cols), cols, len(q.Columns))
	}

	var out [][]any
	ptrs := make([]any, len(cols))
	for rows.Next() {
		vals := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("%s (%s): scan row %d: %w", q.ID, q.Name, len(out), err)
		}
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				vals[i] = string(b)
			}
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s (%s): rows.Err: %w", q.ID, q.Name, err)
	}
	return out, nil
}

// CompareResults asserts exact row-by-row, column-by-column ground-truth parity
// between expected (from the pure-Go reference oracle) and actual (from VibeDB).
func CompareResults(q QuerySpec, expected, actual [][]any) error {
	if len(expected) != len(actual) {
		return fmt.Errorf("%s (%s): row count mismatch: got %d, want %d\nexpected sample: %s\nactual sample:   %s",
			q.ID, q.Name, len(actual), len(expected), formatRowsSample(expected, 5), formatRowsSample(actual, 5))
	}
	for r := range expected {
		if len(expected[r]) != len(actual[r]) {
			return fmt.Errorf("%s (%s): row %d column count mismatch: got %d, want %d",
				q.ID, q.Name, r, len(actual[r]), len(expected[r]))
		}
		for c, kind := range q.Columns {
			if err := compareCell(kind, expected[r][c], actual[r][c]); err != nil {
				return fmt.Errorf("%s (%s): row %d col %d mismatch: %w\nexpected row: %s\nactual row:   %s",
					q.ID, q.Name, r, c, err, formatRow(expected[r]), formatRow(actual[r]))
			}
		}
	}
	return nil
}

func compareCell(kind ColKind, exp, act any) error {
	if exp == nil || act == nil {
		if exp == nil && act == nil {
			return nil
		}
		return fmt.Errorf("null mismatch: got %T(%v), want %T(%v)", act, act, exp, exp)
	}
	switch kind {
	case ColString:
		es, ok := exp.(string)
		if !ok {
			return fmt.Errorf("reference expected string, got %T", exp)
		}
		as, ok := act.(string)
		if !ok {
			return fmt.Errorf("got %T(%v), want string %q", act, act, es)
		}
		if es != as {
			return fmt.Errorf("got %q, want %q", as, es)
		}
		return nil

	case ColInt:
		ei, ok := exp.(int64)
		if !ok {
			return fmt.Errorf("reference expected int64, got %T", exp)
		}
		ai, err := toExactInt64(act)
		if err != nil {
			return fmt.Errorf("actual not integer (%v): want %d", err, ei)
		}
		if ei != ai {
			return fmt.Errorf("got %d, want %d", ai, ei)
		}
		return nil

	case ColNumeric:
		er, ok := exp.(*big.Rat)
		if !ok {
			return fmt.Errorf("reference expected *big.Rat, got %T", exp)
		}
		return compareNumeric(er, act, false)

	case ColApproxNumeric:
		er, ok := exp.(*big.Rat)
		if !ok {
			return fmt.Errorf("reference expected *big.Rat, got %T", exp)
		}
		return compareNumeric(er, act, true)

	default:
		return fmt.Errorf("unknown ColKind %d", kind)
	}
}

func toExactInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Trunc(x) != x {
			return 0, fmt.Errorf("non-integral float64 %g", x)
		}
		return int64(x), nil
	case string:
		if i, err := strconv.ParseInt(x, 10, 64); err == nil {
			return i, nil
		}
		r, ok := new(big.Rat).SetString(x)
		if !ok || !r.IsInt() || !r.Num().IsInt64() {
			return 0, fmt.Errorf("non-integral string %q", x)
		}
		return r.Num().Int64(), nil
	default:
		return 0, fmt.Errorf("unexpected type %T(%v)", v, v)
	}
}

func compareNumeric(exp *big.Rat, act any, approx bool) error {
	switch x := act.(type) {
	case int64:
		ar := big.NewRat(x, 1)
		if exp.Cmp(ar) == 0 {
			return nil
		}
		if approx {
			return compareRatApprox(exp, ar)
		}
		return fmt.Errorf("got %d, want %s", x, exp.FloatString(6))

	case string:
		ar, ok := new(big.Rat).SetString(x)
		if !ok {
			return fmt.Errorf("cannot parse numeric string %q (want %s)", x, exp.FloatString(6))
		}
		if exp.Cmp(ar) == 0 {
			return nil
		}
		if approx {
			return compareRatApprox(exp, ar)
		}
		return fmt.Errorf("got %s, want %s", x, exp.FloatString(6))

	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Errorf("got non-finite float64 %v, want %s", x, exp.FloatString(6))
		}
		ef, _ := exp.Float64()
		diff := math.Abs(x - ef)
		scale := math.Max(1.0, math.Abs(ef))
		tol := 1e-9
		if approx {
			tol = 1e-6
		}
		if diff <= tol*scale {
			return nil
		}
		return fmt.Errorf("got %.10g, want %.10g (exact %s, diff=%g)", x, ef, exp.FloatString(6), diff)

	default:
		return fmt.Errorf("unexpected numeric type %T(%v), want %s", act, act, exp.FloatString(6))
	}
}

func compareRatApprox(exp, act *big.Rat) error {
	ef, _ := exp.Float64()
	af, _ := act.Float64()
	diff := math.Abs(af - ef)
	scale := math.Max(1.0, math.Abs(ef))
	if diff <= 1e-6*scale {
		return nil
	}
	return fmt.Errorf("got %s (%.10g), want %s (%.10g), diff=%g",
		act.FloatString(8), af, exp.FloatString(8), ef, diff)
}

func formatRow(row []any) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, v := range row {
		if i > 0 {
			b.WriteString(", ")
		}
		switch x := v.(type) {
		case *big.Rat:
			b.WriteString(x.FloatString(6))
		case string:
			b.WriteString(strconv.Quote(x))
		default:
			fmt.Fprint(&b, v)
		}
	}
	b.WriteByte(']')
	return b.String()
}

func formatRowsSample(rows [][]any, limit int) string {
	n := min(len(rows), limit)
	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString("; ")
		}
		b.WriteString(formatRow(rows[i]))
	}
	if len(rows) > n {
		fmt.Fprintf(&b, "; ... (%d total)", len(rows))
	}
	b.WriteByte(']')
	return b.String()
}
