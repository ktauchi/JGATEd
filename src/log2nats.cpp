#include <csignal>
#include <locale>
#include <thread>
#include <iostream>
#include <fstream>

#include <boost/program_options.hpp>
namespace po = boost::program_options;

#include <boost/multiprecision/cpp_int.hpp>
namespace mp = boost::multiprecision;

#include <boost/asio.hpp>
namespace asio = boost::asio;

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/geometry.hpp>

#include <boost/regex.hpp>

#include <boost/version.hpp>

//#include <apr_version.h>
//#include <apu_version.h>

#include <nats/nats.h>

#include <log4cxx/logger.h>
#include <log4cxx/logmanager.h>

#include <msgpack.hpp>

#include "typedef.hpp"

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

static log4cxx::LoggerPtr loggerPtr = log4cxx::Logger::getLogger(__FILE__);

int main(int argc, const char * const argv[]){
	std::setlocale(LC_CTYPE, "ja_JP.UTF-8");

	std::string url;
	std::string file;
	std::string prefix;
	try{
		po::options_description description(std::string(argv[0]) + " options");
		description.add_options()
			("help", "help message")
			("nats,n", po::value<std::string>(&url)->value_name("nats")->required(), "nats url")
			("prefix,p", po::value<std::string>(&prefix)->value_name("prefix")->default_value(""), "subject prefix")
			("file,f", po::value<std::string>(&file)->value_name("file")->required(), "file")
		;
		
		po::variables_map vm;
		po::store(po::parse_command_line(argc, argv, description), vm);
		
		if(vm.count("help")){
			std::cout << description << std::endl;
			return 0;
		}
		po::notify(vm);
	}catch(const std::exception &e){
		std::cerr << e.what() << std::endl;
		return -1;
	}
	
	LOG4CXX_INFO(loggerPtr, "boost version: " << BOOST_LIB_VERSION);
	LOG4CXX_INFO(loggerPtr, "NATS version: " << nats_GetVersion());
	
	try{
		natsStatus s;
		natsConnection *connection;
		natsStatistics *statistics;
		natsOptions *options;
		
		s = natsOptions_Create(&options);
		if(NATS_OK != s){
			LOG4CXX_ERROR(loggerPtr, "nats options create failed.");
			throw std::runtime_error("nats options create faield.");
		}
		
		LOG4CXX_DEBUG(loggerPtr, "url: " << url);
		s = natsConnection_ConnectTo(&connection, url.c_str());
		if(NATS_OK != s){
			LOG4CXX_ERROR(loggerPtr, "nats connection failed.");
			throw std::runtime_error("nats connection faield.");
		}
		
		std::ifstream ifs(file, std::ios::binary);
		std::string line;
		boost::regex  r("- subject: (.*){(.*)}");
		boost::regex rkv("\\[(.*?)=(.*)\\]");
		
		while(std::getline(ifs, line)){
			boost::smatch m;
			if(boost::regex_search(line, m, r)){
				const std::string &subject = m.str(1);
				const std::string &data = m.str(2);
				
				LOG4CXX_INFO(loggerPtr, "subject: " << subject << ", {" << data << "}");
				
				std::vector<std::string> result;
				boost::algorithm::split(result, data, boost::is_any_of("[]"));
				
				map_t m;
				for(auto it = result.begin(); it != result.end(); it++){
					if(!it->empty()){
						auto pos = it->find('=');
						const string_t k(*it, 0, pos);
						const string_t v(*it, pos + 1, it->size() - (pos + 1));
						
						//LOG4CXX_DEBUG(loggerPtr, "key: [" << k << "], value: [" << v << "]");
						m[k] = v;
					}
				}
				if(!m.empty()){
					msgpack::sbuffer sbuffer;
					msgpack::pack(sbuffer, m);
					
					std::string natsSubject = (prefix.empty() ? prefix : prefix + ".") + subject;
					std::stringstream ss;
					for(auto it = m.begin(); it != m.end(); it++){
						ss << (it == m.begin() ? "" : ", ") << it->first << "=" << it->second;
					}
					LOG4CXX_DEBUG(loggerPtr, "natsSubject: " << natsSubject << ", " << ss.str());
					
					if(NATS_OK != (s = natsConnection_Publish(connection, subject.c_str(), sbuffer.data(), sbuffer.size()))){
						LOG4CXX_ERROR(loggerPtr, "nats publish failed.");
					}
				}
			}
			
		}
	}catch(std::exception &e){
		LOG4CXX_ERROR(loggerPtr, e.what());
	}
	
	log4cxx::LogManager::shutdown();
	return 0;
}

