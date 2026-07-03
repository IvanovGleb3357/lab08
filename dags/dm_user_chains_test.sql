--начало cte: добавить предыдущее действие page_url_path и confirmation_group
WITH core_events_processed AS
  (SELECT * ,
          countIf(prev_page_url_path = '/confirmation') OVER (PARTITION BY click_id
                                                              ORDER BY event_timestamp ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS confirmation_group
   FROM
     (SELECT * ,
             lag(page_url_path) OVER (PARTITION BY click_id
                                      ORDER BY event_timestamp) AS prev_page_url_path
      FROM core_events_dm)
   ORDER BY click_id,
            event_timestamp) 
--конец cte
--подзапрос 1: формирование списков
SELECT click_id,
       user_custom_id,
       browser_name,
       device_type,
       referer_medium,
       utm_medium,
       utm_source,
       utm_content,
       utm_campaign,
       arrayMap(x -> x.2, sorted) AS event_timestamp_arr,
       arrayMap(x -> x.3, sorted) AS page_url_path_arr
   FROM
   --подзапрос 2: мап списков с одним и тем же порядком: по click_id, event_timestamp
     (SELECT click_id,
             user_custom_id,
             browser_name,
             device_type,
             referer_medium,
             utm_medium,
             utm_source,
             utm_content,
             utm_campaign,
             arraySort(groupArray(tuple(click_id, event_timestamp, page_url_path))) AS sorted
      FROM core_events_processed
      GROUP BY click_id,
             user_custom_id,
             browser_name,
             device_type,
             referer_medium,
             utm_medium,
             utm_source,
             utm_content,
             utm_campaign,
             confirmation_group)
ORDER BY click_id
