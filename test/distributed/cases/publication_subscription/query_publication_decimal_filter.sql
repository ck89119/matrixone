drop account if exists decimal_author;
drop account if exists decimal_reader;
create account decimal_author admin_name 'admin' identified by '111';
create account decimal_reader admin_name 'admin' identified by '111';

-- @session:id=1&user=decimal_author:admin&password=111
create database src;
use src;
set div_precision_increment = 4;
create table amounts(id int primary key, c decimal(10,2), d decimal(10,2), cutoff decimal(16,6));
insert into amounts values (1,1,3,0.333333), (2,2,3,0.666667), (3,3,3,1);
create table limits(id int primary key, cutoff decimal(16,6));
insert into limits select id, cutoff from amounts;
select id, c/d as ratio from amounts order by id;
select id from amounts where c/d = cutoff order by id;
select id from amounts where c/d > cutoff order by id;
select id from amounts where c/d < cutoff order by id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d = b.cutoff order by a.id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d > b.cutoff order by a.id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d < b.cutoff order by a.id;

create publication bad_where database src query
    (select id from amounts where c/d = cutoff) account decimal_reader;
create publication bad_on database src query
    (select a.id from amounts a join limits b on a.id = b.id and a.c/a.d = b.cutoff) account decimal_reader;
create publication bad_nested database src query
    (select id from amounts where (c/d + 0) > cutoff) account decimal_reader;
show publications;

-- 保存发布方普通 SELECT 算出的商，再比较两租户看到的完整行集。
create table ratios(id int primary key, ratio decimal(18,8), cutoff decimal(16,6));
insert into ratios select id, c/d, cutoff from amounts;
create publication by_where database src query
    (select id from ratios where ratio = cutoff) account decimal_reader;
create publication by_join database src query
    (select a.id from ratios a join limits b on a.id = b.id and a.ratio = b.cutoff) account decimal_reader;
-- @session

-- @session:id=2&user=decimal_reader:admin&password=111
set div_precision_increment = 12;
create database sub_w from decimal_author publication by_where;
create database sub_j from decimal_author publication by_join;
select id from sub_w.by_where order by id;
select id from sub_j.by_join order by id;
drop database sub_w;
drop database sub_j;
-- @session

drop account decimal_reader;
drop account decimal_author;
