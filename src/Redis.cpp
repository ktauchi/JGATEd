/*
 *
 */
#include "Redis.hpp"

#include <string>

#include <log4cxx/logger.h>


static log4cxx::LoggerPtr loggerPtr = log4cxx::Logger::getLogger(__FILE__);

const char *Redis::XADD = "XADD";
const char *Redis::SYSTEM_TIMESTAMP_ID = "*";


int Redis::init(void){
	
	if(!unixsocket.empty()){
		context = redisConnectUnix(unixsocket.c_str());
		if(context->err){
			LOG4CXX_ERROR(loggerPtr, "redisConnectUnix() failed. - " << context->errstr << ", unixsocket: " << unixsocket);
			return context->err;
		}
		LOG4CXX_INFO(loggerPtr, "redisConnectUnix() success. - unixsocket: " << unixsocket);
	}else{
		context = redisConnect(host.c_str(), port);
		if(context->err){
			LOG4CXX_ERROR(loggerPtr, "redisConnect() failed. - " << context->errstr << ", host: " << host << ", port: " << port);
			return context->err;
		}
		LOG4CXX_INFO(loggerPtr, "redisConnect() success. - host: " << host << ", port: " << port);
	}
	
	return REDIS_OK;
}

int Redis::start(void){
	int rc = REDIS_OK;
	
	try{
		thread = new std::thread(&Redis::processWorker, this);
		//thread->detach();
	}catch(std::exception &e){
		LOG4CXX_ERROR(loggerPtr, e.what());
		rc = REDIS_ERR;
	}
	
	return rc;
}

int Redis::stop(void){
	
	isRunning = false;
	
	try{
		commandQueue.abort();
	}catch(std::exception &e){
		LOG4CXX_DEBUG(loggerPtr, e.what());
	}
	
	return REDIS_OK;
}

int Redis::release(void){
	
	try{
		thread->join();
	}catch(std::exception &e){
		LOG4CXX_DEBUG(loggerPtr, e.what());
	}
	
	redisFree(context);
	
	return REDIS_OK;
}

void Redis::processWorker(void){
	
	while(isRunning){
		try{
			vector_t args;
			commandQueue.pop(args);	// blocking pop
			std::vector<const char *> argv;
			std::vector<size_t> argvlen;
			for(auto it = args.begin(); args.end() != it; it++){
				argv.emplace_back(it->c_str());
				argvlen.emplace_back(it->size());
			}
			void *r = redisCommandArgv(context, args.size(), argv.data(), argvlen.data());
			if(!r){
				freeReplyObject(r);
			}
		}catch(std::exception &e){
			if(isRunning){
				LOG4CXX_ERROR(loggerPtr, e.what());
			}
		}
	}
	LOG4CXX_DEBUG(loggerPtr, "redisWorker() finish.");
	
	return;
}

