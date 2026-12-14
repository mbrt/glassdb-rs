//! The consistency conditions 1 to 4 of the specification.
//!
//! The checks read the database in many transactions, because a district can
//! have more orders than one transaction can read. So they hold only when no
//! transaction runs.

use glassdb::{Database, Error, KeyScan};

use crate::Config;
use crate::schema::{
    DISTRICTS, DistrictId, DistrictNext, Order, Tables, WarehouseId, Ytd, decode, key,
};

/// The reads of one transaction of the checks, below the default limit of
/// 4,096 operations.
const READS: usize = 1_000;

/// One condition that does not hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub condition: u8,
    pub warehouse: WarehouseId,
    pub district: Option<DistrictId>,
    pub detail: String,
}

/// Checks the consistency conditions 1 to 4 for every warehouse and district,
/// and returns the ones that do not hold.
pub async fn check(
    db: &Database,
    tables: &Tables,
    config: &Config,
) -> Result<Vec<Violation>, Error> {
    let mut violations = Vec::new();
    for w in 1..=config.warehouses {
        let warehouse = warehouse_ytd(db, tables, config, w).await?;
        let mut districts = 0;
        for d in 1..=DISTRICTS {
            districts += district_ytd(db, tables, w, d).await?;
            violations.extend(check_district(db, tables, w, d).await?);
        }
        if warehouse != districts {
            violations.push(Violation {
                condition: 1,
                warehouse: w,
                district: None,
                detail: format!("W_YTD {warehouse} != sum(D_YTD) {districts}"),
            });
        }
    }
    Ok(violations)
}

async fn warehouse_ytd(
    db: &Database,
    tables: &Tables,
    config: &Config,
    w: WarehouseId,
) -> Result<i64, Error> {
    db.tx(|tx| async move {
        let mut sum = 0;
        for shard in 0..config.ytd_shards {
            let value = tx
                .read(&tables.warehouse_ytd, &key::warehouse_ytd(w, shard))
                .await?;
            sum += decode::<Ytd>(&value.unwrap_or_default())?.cents;
        }
        Ok(sum)
    })
    .await
}

async fn district_ytd(
    db: &Database,
    tables: &Tables,
    w: WarehouseId,
    d: DistrictId,
) -> Result<i64, Error> {
    db.tx(|tx| async move {
        let value = tx.read(&tables.district_ytd, &key::district(w, d)).await?;
        Ok(decode::<Ytd>(&value.unwrap_or_default())?.cents)
    })
    .await
}

/// Checks the conditions 2 to 4 of one district.
async fn check_district(
    db: &Database,
    tables: &Tables,
    w: WarehouseId,
    d: DistrictId,
) -> Result<Vec<Violation>, Error> {
    let prefix = &key::district(w, d);
    let (next, orders, new_orders, lines) = db
        .tx(|tx| async move {
            let next = tx.read(&tables.district_next, prefix).await?;
            let next = decode::<DistrictNext>(&next.unwrap_or_default())?.order;
            let orders = tx.scan_keys(&tables.order, KeyScan::prefix(prefix)).await?;
            let new_orders = tx
                .scan_keys(&tables.new_order, KeyScan::prefix(prefix))
                .await?;
            let lines = tx
                .scan_keys(&tables.order_line, KeyScan::prefix(prefix))
                .await?;
            Ok((
                next,
                orders.into_keys(),
                new_orders.into_keys(),
                lines.len(),
            ))
        })
        .await?;
    let mut ol_count = 0usize;
    for batch in orders.chunks(READS) {
        ol_count += db
            .tx(|tx| async move {
                let mut sum = 0;
                for order in batch {
                    let value = tx.read(&tables.order, order).await?;
                    sum += usize::from(decode::<Order>(&value.unwrap_or_default())?.lines);
                }
                Ok(sum)
            })
            .await?;
    }

    let violation = |condition, detail| Violation {
        condition,
        warehouse: w,
        district: Some(d),
        detail,
    };
    let mut violations = Vec::new();
    let max_order = orders.last().map(|k| key::order_of(k));
    let max_new = new_orders.last().map(|k| key::order_of(k));
    let min_new = new_orders.first().map(|k| key::order_of(k));
    if max_order != Some(next - 1) || max_new.is_some_and(|max| max != next - 1) {
        violations.push(violation(
            2,
            format!(
                "D_NEXT_O_ID - 1 = {}, max(O_ID) = {max_order:?}, max(NO_O_ID) = {max_new:?}",
                next - 1
            ),
        ));
    }
    if let (Some(min), Some(max)) = (min_new, max_new)
        && (max - min + 1) as usize != new_orders.len()
    {
        violations.push(violation(
            3,
            format!("{} new orders from {min} to {max}", new_orders.len()),
        ));
    }
    if ol_count != lines {
        violations.push(violation(
            4,
            format!("sum(O_OL_CNT) = {ol_count}, order lines = {lines}"),
        ));
    }
    Ok(violations)
}
