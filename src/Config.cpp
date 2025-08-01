/*
 *
 */
#include "Config.h"

#include <string>

#include <boost/property_tree/ini_parser.hpp>
namespace pt = boost::property_tree;

#include <boost/algorithm/string.hpp>

#include <log4cxx/logger.h>

#include "JGATE.hpp"
#include "Redis.hpp"
#include "MQTT.hpp"

static const char *_NOCHDIR_ = "nochdir";
static const char *_NOCLOSE_ = "noclose";

static const char *_JGATE_ = "JGATE";
static const char *_REDIS_ = "redis";
static const char *_MQTT_ = "mqtt";

static const char *_USER_ = "user";
static const char *_PASS_ = "pass";
static const char *_GATEWAY_NODE_ = "gatewayNode";
static const char * _PORT_ = "port";
static const char * _APPL_IDENT_ = "applIdent";

static const char *_TIMEOUT_ = "timeout";

static const char *_COUNTRY_ = "country";
static const char *_MARKETS_ = "markets";
static const char *_PARTITION_ = "partition";

static const char *_HOST_ = "host";
static const char *_UNIXSOCKET_ = "unixsocket";

static const char *_ID_ = "id";
static const char *_KEEPALIVE_ = "keepalive";

static log4cxx::LoggerPtr loggerPtr = log4cxx::Logger::getLogger(__FILE__);

Config *pConfig = NULL;

int ConfigRead(const std::string &configFile){
	int rc = 0;
	
	try{
		pt::ptree ptRoot;
		pt::ini_parser::read_ini(configFile, ptRoot);
		
		pConfig = new Config(ptRoot.get<int>(_NOCHDIR_, 0), ptRoot.get<int>(_NOCLOSE_, 0));
		
		pt::ptree ptJGATE = ptRoot.get_child(_JGATE_);
		
		std::string line;
		std::vector<std::string> v;
		
		std::vector<uint8_t> markets;
		line = ptJGATE.get<std::string>(_MARKETS_);
		boost::split(v, line, boost::is_any_of(", "), boost::token_compress_on);
		for(auto it = v.begin(); v.end() != it; it++){
			markets.push_back(std::stoi(*it));
		}
		
		std::vector<uint8_t> partition;
		line = ptJGATE.get<std::string>(_PARTITION_);
		boost::split(v, line, boost::is_any_of(", "), boost::token_compress_on);
		for(auto it = v.begin(); v.end() != it; it++){
			partition.push_back(std::stoi(*it));
		}
		
		pJGATEConfig = new JGATEConfig(ptJGATE.get<std::string>(_USER_)
			, ptJGATE.get<std::string>(_PASS_)
			, ptJGATE.get<std::string>(_GATEWAY_NODE_)
			, ptJGATE.get<int>(_PORT_)
			, ptJGATE.get<std::string>(_APPL_IDENT_)
			, ptJGATE.get<int>(_TIMEOUT_)
			, ptJGATE.get<uint8_t>(_COUNTRY_)
			, markets
			, partition
		);
		
		pt::ptree ptRedis = ptRoot.get_child(_REDIS_);
		
		pRedisConfig = new RedisConfig(ptRedis.get<std::string>(_HOST_, "")
			, ptRedis.get<int>(_PORT_, 0)
			, ptRedis.get<std::string>(_UNIXSOCKET_, "")
		);
		
		pt::ptree ptMQTT = ptRoot.get_child(_MQTT_);
		pMQTTConfig = new MQTTConfig(ptMQTT.get<std::string>(_HOST_, "localhost")
			, ptMQTT.get<int>(_PORT_, 1883)
			, ptMQTT.get<int>(_KEEPALIVE_, 60)
			, ptMQTT.get<std::string>(_ID_, "mqtt")
		);
		
	}catch(const std::exception &e){
		LOG4CXX_ERROR(loggerPtr, e.what());
		rc = -1;
	}catch(...){
		const std::exception_ptr ep = std::current_exception();
		LOG4CXX_ERROR(loggerPtr, "Unknown exception");
		rc = -1;
	}
	
	return rc;
}

void ConfigRelease(void){
	if(NULL != pConfig){
		delete pConfig;
	}
}

