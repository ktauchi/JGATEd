#!/usr/local/groovy/bin/groovy

// groovy -Dlog4j.configurationFile=./influxdb-util.xml influxdb-util.groovy ...

import groovy.sql.Sql;

import java.text.SimpleDateFormat
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.FileSystems;
import java.util.concurrent.TimeUnit;

import org.apache.commons.cli.Option

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.influxdb.InfluxDBFactory;
import org.influxdb.InfluxDB;
import org.influxdb.dto.Query;
import org.influxdb.InfluxDB.ResponseFormat;
import okhttp3.OkHttpClient;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.math.NumberUtils;

@groovy.transform.Field Logger logger;
logger = LoggerFactory.getLogger(this.getClass().getName());

try{
	sql = Sql.newInstance("jdbc:mysql://localhost:3306/JGATE?useSSL=false&characterEncoding=utf8", "nobody", "", "com.mysql.cj.jdbc.Driver");
}catch(Exception e){
	logger.error(e.getMessage());
	System.exit(0);
}

// defaultDays 分のデータを残す
long defaultDays = 30;
def cli = new CliBuilder(usage: this.getClass().getSimpleName(), header: "Options:");
cli.with{
	days required: false, args: 1, argName: 'days', String.format("influxdb truncate data days, default: %d", defaultDays);
	
	_(longOpt: 'trunc', 'truncate influxdb')
	_(longOpt: 'help', 'print this message');
};
def options = cli.parse(args);

if(options.help){
	cli.usage();
	return 0;
}

if(options.days){
	if(1 < NumberUtils.toLong(options.days)){
		defaultDays = NumberUtils.toLong(options.days);
	}
}

long msec = 0;
try{
	sql.eachRow('''
SELECT (unix_timestamp(date(`clearing_date`)) + (6 * 60 * 60)) * 1000 AS `mec`
FROM `clearing_date`
GROUP BY `clearing_date`
ORDER BY date(`clearing_date`) DESC
LIMIT 1 OFFSET ?
''', [defaultDays]){ row ->
		msec = row[0];
	};
}catch(Exception e){
	logger.error(e.getMessage());
	System.exit(-1);
}

logger.info("msec: {} - {}", msec, String.format("%1\$tY%1\$tm%1\$td %1\$tH:%1\$tM:%1\$tS", new Date(msec)));
if(0 == msec){
	System.exit(0);
}

// influxdb 切り詰め処理
if(options.trunc){
	OkHttpClient.Builder client = new OkHttpClient.Builder().connectTimeout(40, TimeUnit.SECONDS).readTimeout(60, TimeUnit.SECONDS).writeTimeout(60, TimeUnit.SECONDS);;
	String INFLUX_URL = "http://localhost:8086/";
	String INFLUX_USER = "jpx";
	String INFLUX_PASSWD = "jpx";
	InfluxDB influxDB = InfluxDBFactory.connect(INFLUX_URL, INFLUX_USER, INFLUX_PASSWD, client, ResponseFormat.MSGPACK);

	String dbName = "JGATE";
	
	["ask", "bid", "btt", "mib", "mii", "pl", "pvs"].each{ table ->
		Query query = new Query(String.format('''DELETE FROM "%s" WHERE "time" < %d''', table, TimeUnit.MILLISECONDS.toNanos(msec)), dbName);
		logger.info("query: {}", query.getCommand());
		influxDB.query(query);
	};
}

System.exit(0);

