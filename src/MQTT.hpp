#ifndef __MQTT_H__
#define __MQTT_H__

#include <string>

class MQTTConfig{
public:
	std::string host;
	int port;
	int keepalive;
	std::string id;
	
	MQTTConfig(const std::string &_host
		, const int _port
		, const int _keepalive
		, const std::string &_id
	) : host(_host)
		, port(_port)
		, keepalive(_keepalive)
		, id(_id)
	{
	}
	
	~MQTTConfig() = default;
private:
	// constructor
	MQTTConfig() = delete;
	
	// copy constructor/assignment
	MQTTConfig(const MQTTConfig &) = delete;
	MQTTConfig& operator = (const MQTTConfig &) = delete;
	
	// move constructor/assignment
	MQTTConfig(MQTTConfig &&) = delete;
	MQTTConfig& operator = (MQTTConfig &&) = delete;
	
	// destractor
	//~Config() = delete;
};

extern MQTTConfig *pMQTTConfig;

#endif	// __MQTT_H__

