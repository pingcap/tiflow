drop database if exists `sync_collation_increment2`;
-- Unlike source 1, rely on the upstream utf8mb3 default for the database, table and column.
create database `sync_collation_increment2` character set utf8mb3;
use `sync_collation_increment2`;
create table t1 (id int, name varchar(20), primary key(`id`)) character set utf8mb3;
insert into t1 (id, name) values (1, 'Aa'), (2, 'aA');
create table t2 (id int, name varchar(20) character set utf8mb3, primary key(`id`)) character set latin1 collate latin1_bin;
insert into t2 (id, name) values (1, 'Aa'), (2, 'aA');
set collation_server = utf8_general_ci;
drop database if exists `sync_collation_server2`;
create database `sync_collation_server2`;
use `sync_collation_server2`;
create table t1 (id int, name varchar(20), primary key(`id`));
insert into t1 (id, name) values (1, 'Aa'), (2, 'aA');
