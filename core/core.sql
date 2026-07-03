--Core слой и широкая таблица со всеми параметрами события
--Таблицы без дублей
--browser
create table core_browser_events
ENGINE = ReplacingMergeTree()
ORDER BY (click_id, event_id)
AS
	select *
	from raw_browser_events;

CREATE MATERIALIZED VIEW mv_browser_events
TO core_browser_events
AS
SELECT *
FROM raw_browser_events;
--OPTIMIZE TABLE core_browser_events FINAL;

--devices
create table core_device_events
ENGINE = ReplacingMergeTree()
ORDER BY (click_id)
AS
	select *
	from raw_device_events;

CREATE MATERIALIZED VIEW mv_device_events
TO core_device_events
AS
SELECT *
FROM raw_device_events;

--geo
create table core_geo_events
ENGINE = ReplacingMergeTree()
ORDER BY (click_id)
AS
	select *
	from raw_geo_events;

CREATE MATERIALIZED VIEW mv_geo_events
TO core_geo_events
AS
SELECT *
FROM raw_geo_events;

--location
create table core_location_events
ENGINE = ReplacingMergeTree()
ORDER BY (event_id)
AS
	select *
	from raw_location_events;

CREATE MATERIALIZED VIEW mv_location_events
TO core_location_events
AS
SELECT *
FROM raw_location_events;

--выполнить в даге после вставки, чтобы в core сразу удалились дубли а не когда-то
--если много данных, то это процесс тяжелый, можно добавить партиционирование по дням в создание таблиц core
--предположим, что данных у нас так много, поэтому будем убирать дубли во всей таблице, а не внутри партиций
OPTIMIZE TABLE core_browser_events FINAL;
OPTIMIZE TABLE core_geo_events FINAL;
OPTIMIZE TABLE core_device_events FINAL;
OPTIMIZE TABLE core_location_events FINAL;

--проверка
select click_id, count(*) cnt
from core_device_events
group by click_id
order by cnt desc
limit 3

--core-витрина без дублей. Думаю, нужно добавить в аэрфлоу, чтобы докидывала в нее данные
create table core_events_dm
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (click_id, event_id, event_timestamp) 
AS
	select 
	b.click_id click_id,     
	b.event_id event_id,
	toDateTime64(event_timestamp, 6) event_timestamp,  
	toStartOfHour(toDateTime64(event_timestamp, 6))event_timestamp_hour, 
	event_type,       
	browser_name,     
	browser_language, 
	browser_user_agent,
	page_url,         
	page_url_path,    
	referer_url,      
	referer_medium,   
	utm_medium,       
	utm_source,       
	utm_content,      
	utm_campaign,     
	geo_country,      
	geo_timezone,     
	geo_region_name,  
	ip_address,       
	geo_latitude,     
	geo_longitude,    
	device_type,      
	device_is_mobile, 
	user_custom_id,   
	user_domain_id,   
	os,               
	os_name,          
	os_timezone  
	from (
	select * from core_browser_events b
	inner join core_location_events l on b.event_id = l.event_id
	inner join core_geo_events g on b.click_id = g.click_id
	inner join core_device_events d on b.click_id = d.click_id
	) a

--в предыдущий запрос добавить фильтр на сегодняшнюю дату, чтобы в даге вставляли данные за сегодня
--и возможно не лишним будет удалять дубли
OPTIMIZE TABLE core_location_events PARTITION toYYYYMMDD(today()) FINAL;



