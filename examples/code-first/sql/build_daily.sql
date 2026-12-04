insert into daily_revenue (day, orders, revenue)
select order_date, count(*), coalesce(sum(total), 0)
from raw_orders
where order_date = ?1
group by order_date
on conflict (day) do update
  set orders = excluded.orders, revenue = excluded.revenue
