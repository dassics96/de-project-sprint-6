--Запросы sql финального проекта
--Step 3
CREATE TABLE VT26011598B21D__STAGING.group_log
(
    group_id int NOT NULL,
    user_id int,
    user_id_from int,
    event varchar(100),
    datetime timestamp
)
order by group_id,user_id
segmented by hash(group_id) all nodes
PARTITION BY datetime::date
GROUP BY calendar_hierarchy_day(datetime::date, 3, 2)
;                   

--Step 4
drop table if exists VT26011598B21D__DWH.l_user_group_activity;

create table VT26011598B21D__DWH.l_user_group_activity
(
    hk_l_user_group_activity bigint primary key,
    hk_user_id bigint not null CONSTRAINT fk_l_user_group_activity_user REFERENCES VT26011598B21D__DWH.h_users (hk_user_id),
    hk_group_id bigint not null CONSTRAINT fk_l_user_group_activity_group REFERENCES VT26011598B21D__DWH.h_groups (hk_group_id),
    load_dt datetime,
    load_src varchar(20)
)
order by load_dt
SEGMENTED BY hk_l_user_group_activity all nodes
PARTITION BY load_dt::date
GROUP BY calendar_hierarchy_day(load_dt::date, 3, 2);

--Step 5
INSERT INTO VT26011598B21D__DWH.l_user_group_activity(hk_l_user_group_activity, hk_user_id,hk_group_id,load_dt,load_src)

select distinct
   hash(hu.hk_user_id,hg.hk_group_id),   
   hu.hk_user_id,
   hg.hk_group_id,
   now() as load_dt,
   's3' as load_src
from VT26011598B21D__STAGING.group_log as gl
left join VT26011598B21D__DWH.h_users as hu on hu.user_id=gl.user_id
left join VT26011598B21D__DWH.h_groups as hg on hg.group_id=gl.group_id 
;

--Step 6
drop table if exists VT26011598B21D__DWH.s_auth_history;

create table VT26011598B21D__DWH.s_auth_history
(
hk_l_user_group_activity bigint not null CONSTRAINT fk_s_auth_history_l_user_group_activity REFERENCES VT26011598B21D__DWH.l_user_group_activity (hk_l_user_group_activity),
user_id_from integer,
event varchar(100),
event_dt datetime,
load_dt datetime,
load_src varchar(20)
)
order by load_dt
SEGMENTED BY hk_l_user_group_activity all nodes
PARTITION BY load_dt::date
GROUP BY calendar_hierarchy_day(load_dt::date, 3, 2);

INSERT INTO VT26011598B21D__DWH.s_auth_history(hk_l_user_group_activity, user_id_from,event,event_dt,load_dt,load_src)

select 
       luga.hk_l_user_group_activity,
       gl.user_id_from,
       gl.event,
       gl.datetime as event_dt,
       now() as load_dt,
       's3' as load_src
from VT26011598B21D__STAGING.group_log as gl
left join VT26011598B21D__DWH.h_groups as hg on gl.group_id = hg.group_id
left join VT26011598B21D__DWH.h_users as hu on gl.user_id = hu.user_id
left join VT26011598B21D__DWH.l_user_group_activity as luga on hg.hk_group_id = luga.hk_group_id and hu.hk_user_id = luga.hk_user_id
;

--Step 7 
--Ответ бизнесу
with user_group_messages as (
    
           SELECT  
           lgd.hk_group_id,
           count(distinct luga.hk_user_id) as cnt_users_in_group_with_messages
FROM VT26011598B21D__DWH.l_groups_dialogs as lgd
inner join l_user_group_activity as luga ON luga.hk_group_id=lgd.hk_group_id
Where lgd.hk_message_id is not null
group by  lgd.hk_group_id
)

,user_group_log as (
    select 
          luga.hk_group_id,
          count( distinct luga.hk_user_id) as cnt_added_users
    from VT26011598B21D__DWH.l_user_group_activity as luga
    inner join VT26011598B21D__DWH.s_auth_history as sah on sah.hk_l_user_group_activity=luga.hk_l_user_group_activity
    where event = 'add'
    and sah.user_id_from is null
    and luga.hk_group_id in (select hk_group_id
                                            from VT26011598B21D__DWH.h_groups
                                            order by registration_dt limit 10)
    group by luga.hk_group_id
)

select  ugl.hk_group_id,
        ugl.cnt_added_users,
        ugm.cnt_users_in_group_with_messages,
        (ugm.cnt_users_in_group_with_messages/ugl.cnt_added_users) as group_conversion
from user_group_log as ugl
left join user_group_messages as ugm on ugl.hk_group_id = ugm.hk_group_id
order by ugm.cnt_users_in_group_with_messages / ugl.cnt_added_users desc;