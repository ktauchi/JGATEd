/*
 *
 */
#include "NatsPub.hpp"

#include <string>

#include <msgpack.hpp>

#include <log4cxx/logger.h>

static log4cxx::LoggerPtr loggerPtr = log4cxx::Logger::getLogger(__FILE__);

//const char *Redis::XADD = "XADD";
//const char *Redis::SYSTEM_TIMESTAMP_ID = "*";

namespace msgpack{
MSGPACK_API_VERSION_NAMESPACE(MSGPACK_DEFAULT_API_NS) {
namespace adaptor {

template<>
struct pack<string_t> {
	template <typename Stream> packer<Stream>& operator()(msgpack::packer<Stream> &o, const string_t &v) const {
		o.pack(v.c_str());
		return o;
	}
};

template<>
struct pack<map_t> {
	template <typename Stream> packer<Stream>& operator()(msgpack::packer<Stream> &o, const map_t &m) const {
		o.pack_map(m.size());
		for(auto it = m.begin(); m.end() != it; it++){
			o.pack(it->first);
			o.pack(it->second);
		}
		
		return o;
	}
};

}   // namespace adaptor
}
}   // namespace msgpack

NatsPub::NatsPub(const pt::ptree &config)
	: url(config.get<std::string>("url", ""))
	, prefix(config.get<std::string>("prefix", ""))
	, connection(NULL)
	, statistics(NULL)
	, options(NULL)
{
}

int NatsPub::init(void){
	natsStatus s;
	
	s = natsOptions_Create(&options);
	if(NATS_OK != s){
		LOG4CXX_ERROR(loggerPtr, "nats options create failed.");
		throw std::runtime_error("nats options create faield.");
	}
	
	s = natsConnection_ConnectTo(&connection, url.c_str());
	if(NATS_OK != s){
		LOG4CXX_ERROR(loggerPtr, "nats connection failed.");
		throw std::runtime_error("nats connection faield.");
	}
	
	return NATS_OK;
}

int NatsPub::start(void){
	int rc = NATS_OK;
	
	isRunning = true;
	try{
		thread = new std::thread(&NatsPub::processWorker, this);
		//thread->detach();
	}catch(std::exception &e){
		LOG4CXX_ERROR(loggerPtr, e.what());
		rc = -1;
	}
	
	return rc;
}

int NatsPub::stop(void){
	
	isRunning = false;
	
	try{
		queue.abort();
	}catch(std::exception &e){
		LOG4CXX_DEBUG(loggerPtr, e.what());
	}
	
	return NATS_OK;
}

int NatsPub::release(void){
	
	try{
		thread->join();
	}catch(std::exception &e){
		LOG4CXX_DEBUG(loggerPtr, e.what());
	}
	
	return NATS_OK;
}

void NatsPub::processWorker(void){
	
	while(isRunning){
		try{
			std::shared_ptr<pair_t> pair;
			queue.pop(pair);
			
			string_t subject(prefix + "." + pair->first.c_str());
			std::stringstream ss;
			for(auto it = pair->second.begin(); it != pair->second.end(); it++){
				ss << "[" << it->first << "=" << it->second << "]";
			}
			LOG4CXX_TRACE(loggerPtr, "subject: " << subject << "{" << ss.str() << "}");
			
			msgpack::sbuffer sbuffer;
			msgpack::pack(sbuffer, pair->second);
			
			natsStatus s;
			if(NATS_OK != (s = natsConnection_Publish(connection, subject.c_str(), sbuffer.data(), sbuffer.size()))){
				LOG4CXX_ERROR(loggerPtr, "nats publish failed.");
			}
			/*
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
			*/
		}catch(std::exception &e){
			if(isRunning){
				LOG4CXX_ERROR(loggerPtr, e.what());
			}
		}
	}
	LOG4CXX_DEBUG(loggerPtr, "processWorker() finish.");
	
	return;
}

