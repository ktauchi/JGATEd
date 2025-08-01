#ifndef __JGATE_HPP__
#define __JGATE_HPP__

#include <ostream>
#include <iomanip>
#include <bitset>
#include <string>
#include <vector>
#include <sstream>
#include <map>
#include <cmath>
#include <thread>
#include <queue>

#include <boost/property_tree/ini_parser.hpp>
namespace pt = boost::property_tree;

#include "typedef.hpp"

#include "omni.h"
#include "omniapi.h"
#include "omnifact.h"
#include "omex_ose.h"
#include "om_inttypes.h"

#include <tbb/tbb_allocator.h>
//#include <tbb/scalable_allocator.h>
#include <tbb/concurrent_queue.h>


#include "NatsPub.hpp"

#define SERIES "series"
#define EMPTY ""

inline bool operator == (const series_t &lhs, const series_t &rhs){
	int rc = std::memcmp(&lhs, &rhs, sizeof(series_t));
	return 0 == rc;
}

inline bool operator != (const series_t &lhs, const series_t &rhs){
	int rc = std::memcmp(&lhs, &rhs, sizeof(series_t));
	return 0 != rc;
}

inline bool isNoValue(int32_t rhs){
	return rhs == (1 << 31);
}

// b-tree
struct pdsCompare{
	bool operator () (const price_depth_series_t &lhs, const price_depth_series_t &rhs) const {
		int rc = std::memcmp(&lhs.series, &rhs.series, sizeof(series_t));
		return 0 < rc;
	}
};

typedef std::vector<price_depth_with_volume_t, tbb::tbb_allocator<price_depth_with_volume_t>> pdwv_t;
typedef std::map<price_depth_series_t, pdwv_t, pdsCompare, tbb::tbb_allocator<std::pair<const price_depth_series_t, pdwv_t>>> pdwvCache;

class JGATE{
private:
	std::string user;
	std::string pass;
	std::string gatewayNode;
	int port;
	std::string applIdent;
	int timeout;
	
	NatsPub &natsPub;
	bool isRunning;
	
	int32_t cstatus, txstat;
	omniapi_session_handle omniapiSessionHandle;
	unsigned int ep0;
	
	std::thread *pWorker;
	std::thread *pParser;
	
	tbb::concurrent_bounded_queue<buffer_t> workerQueue;
	
	std::map<int8_t, answer_market_item_t> da7Cache;
	
	//typedef std::vector<price_depth_with_volume_t, tbb::scalable_allocator<price_depth_with_volume_t>> pdwv_t;
	
	//typedef std::map<price_depth_series_t, pdwv_t, _compare, tbb::scalable_allocator<std::pair<const price_depth_series_t, pdwv_t>>> pdwvCache;
	
	pdwvCache bidCache;
	pdwvCache askCache;
	
	std::queue<info_ready_t> rq62Queue;
	std::queue<info_ready_t> iq42Queue;
	
public:
	JGATE(const pt::ptree &config
		, NatsPub &natsPub
	) : user(config.get<std::string>("user"))
		, pass(config.get<std::string>("pass"))
		, gatewayNode(config.get<std::string>("gatewayNode"))
		, port(config.get<int>("port"))
		, applIdent(config.get<std::string>("applIdent"))
		, timeout(config.get<int>("timeout"))
		
		, natsPub(natsPub)
		
		, isRunning(true)
		, omniapiSessionHandle(NULL)
		
		, pWorker(NULL)
		, pParser(NULL)
		
	{
	}
	
	int init(bool isForce = false, const std::string newpasswd = "");
	
	int start(void);
	
	int stop(void);
	
	int release(void);
	
	int32_t dq24(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq3(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq7(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq8(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq46(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq29(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq120(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq122(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq124(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t dq126(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t cq68(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t iq2147(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t ml1(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t uq9(buffer_t &, const search_series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t iq21(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t ui1(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t rq62(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0}, const char *date = NULL);
	int32_t iq42(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0}, const char *date = NULL);
	
	int32_t dq18(buffer_t &, const series_t &series = {0, 0, 0, 0, 0, 0, 0});
	int32_t uq12(buffer_t &);
	
	void processParser(void);
	void processWorker(void);
	
	~JGATE() = default;
private:
	
	// constructor
	JGATE() = delete;
	
	// copy constructor/assignment
	JGATE(const JGATE &) = delete;
	JGATE& operator = (const JGATE &) = delete;
	
	// move constructor/assignment
	JGATE(JGATE &&) = delete;
	JGATE& operator = (JGATE &&) = delete;
	
	// destractor
	//~JGATE() = delete;
	
	int32_t login(bool isForce = false);
	int32_t logout(void);
	
	int subscribe(buffer_t &);
	int subscribeBroadcast(const show_subscr_list_t*);
	
	int bd2(const broadcast_hdr&);
	int bd70(const broadcast_hdr&);
	int bl51(const limit_change_t&);
	int bl52(const limit_change_t&);
	int bo16(const broadcast_hdr_t&);
	int eb10(const broadcast_hdr_t&);
	int bi7(const info_ready_t&);
	int bi9(const info_heartbeat_t&);
	int bi41(const instrument_status_info_t&);
	int bu124(const broadcast_segment_hdr_t&);
	int bu126(const broadcast_segment_hdr_t&);
	
	std::string omniapiMessage(int32_t code){
		char errstr[256];
		
		if(NULL != omniapiSessionHandle){
			uint32_t length = sizeof(errstr);
			omniapi_get_message_ex(omniapiSessionHandle, code, errstr, &length, 1);
		}
		
		return std::string(errstr);
	}
	
	template<typename T> buffer_t omniMessage(const T &data){
		buffer_t buffer(sizeof(omni_message) + sizeof(T));
		
		char *pos = buffer.data();
		omni_message *pMessage = (omni_message *)pos;
		pos += sizeof(omni_message);
		memcpy(pos, &data, sizeof(T));
		pMessage->length_u = sizeof(T);
		
		return buffer;
	}
	
	/*
	 * ref: OMnet+Message+Reference+Introduction_4.1.1408+.pdf, page: 25
	 * ref: J-GATE接続仕様解説書 7.1.1
	 */
	inline char* end(const item_hdr_t *pItemHdr){
		return (char *)pItemHdr + pItemHdr->size_n;
	}
	
	/*
	 * ref: OMnet+Message+Reference+Introduction_4.1.1408+.pdf, page: 23
	 * ref: J-GATE接続仕様解説書 7.1.1
	 */
	inline char* end(const sub_item_hdr *pSubItemHdr){
		return (char *)pSubItemHdr + pSubItemHdr->size_n;
	}
	
	inline char* end(const subscribed_event_t *pSubscribedEvent){
		return (char *)pSubscribedEvent + (sizeof(subscribed_event_t) + pSubscribedEvent->evelen_n);
	}
	
	static const uint8_t BID = 1;
	static const uint8_t ASK = 2;
	inline bool isBid(const price_depth_with_volume_t &pdwv){
		return BID == pdwv.bid_or_ask_c;
	}
	inline bool isAsk(const price_depth_with_volume_t &pdwv){
		return ASK == pdwv.bid_or_ask_c;
	}
	inline bool isBid(const price_depth_delete_levels_t &pddl){
		return BID == pddl.bid_or_ask_c;
	}
	inline bool isAsk(const price_depth_delete_levels_t &pddl){
		return ASK == pddl.bid_or_ask_c;
	}
	
	static const uint8_t ADD = 1;
	static const uint8_t MOD = 2;
	inline bool isAdd(const price_depth_with_volume_t &pdwv){
		return ADD == pdwv.price_depth_operator_c;
	}
	inline bool isMod(const price_depth_with_volume_t &pdwv){
		return MOD == pdwv.price_depth_operator_c;
	}
	
	int cache(pdwv_t &, const price_depth_with_volume_t &);
	int cache(const price_depth_series_t &, const price_depth_with_volume_t &);
	
	int cache(pdwv_t &, const price_depth_delete_levels_t &);
	int cache(const price_depth_series_t &, const price_depth_delete_levels_t &);
	
	
	inline series_t to_series(const series_next_t &seriesNext){
		return {seriesNext.country_c, seriesNext.market_c, seriesNext.instrument_group_c, seriesNext.modifier_c, seriesNext.commodity_n, seriesNext.expiration_date_n, seriesNext.strike_price_i};
	}
	
	inline string_t to_string(int32_t val, const ns_price_tick_t &priceTick){
		return string_t(std::to_string((long double)(val * std::pow(10, -1 * priceTick.dec_in_premium_n))).c_str());
	}
	
	inline string_t to_string(const transaction_type_t &transactionType){
		stringstream_t ss;
		
		ss << transactionType.central_module_c
			<< transactionType.server_type_c
			<< transactionType.transaction_number_n
		;
		
		return ss.str();
	}
	
	inline string_t to_string(const transaction_type_t &transactionType, uint16_t namedStruct){
		stringstream_t ss;
		
		ss << transactionType.central_module_c
			<< transactionType.server_type_c
			<< transactionType.transaction_number_n
			<< "@"
			<< namedStruct
		;
		
		return ss.str();
	}
	
	inline string_t to_string(const broadcast_type_t &broadcastType){
		stringstream_t ss;
		
		ss << broadcastType.central_module_c
			<< broadcastType.server_type_c
			<< broadcastType.transaction_number_n
		;
		
		return ss.str();
	}
	
	inline string_t to_string(const broadcast_type_t &broadcastType, uint16_t namedStruct){
		stringstream_t ss;
		
		ss << broadcastType.central_module_c
			<< broadcastType.server_type_c
			<< broadcastType.transaction_number_n
			<< "@"
			<< namedStruct
		;
		
		return ss.str();
	}
	
	template<typename T> inline string_t to_string(const T val){
		return string_t(std::to_string((T)val).c_str());
	}
	
	inline string_t logfmt(const string_t &i, const int j, const int k){
		stringstream_t ss;
		ss << "[" << i << "," << (j + 1) << "/" << k << "]";
		return ss.str();
	}
	
	template<typename T> inline string_t logfmt(const string_t &i, const int j, const int k, const T &l){
		stringstream_t ss;
		ss << "[" << i << "," << (j + 1) << "/" << k << "] " << l;
		return ss.str();
	}
	
	inline string_t logfmt(const string_t &i, const int j, const int k, const int l, const int m){
		stringstream_t ss;
		ss << "[" << i << "," << (j + 1) << "/" << k << "," << (l + 1) << "/" << m << "]";
		return ss.str();
	}
	
	template<typename T> inline string_t logfmt(const string_t &i, const int j, const int k, const int l, const int m, const T &n){
		stringstream_t ss;
		ss << "[" << i << "," << (j  + 1) << "/" << k << "," << (l + 1) << "/" << m << "] " << n;
		return ss.str();
	}
	
};	// class JGATE

/*
 * ref: J-GATE接続仕様解説書第, 7.2.2.2
 *
 * Market 単位 = Country Number, Market Code
 * Instrument Type 単位 = Country Number, Market Code, Instrument Group
 * Instrument Class 単位 = Country Number, Market Code, Instrument Group, Modifier = 0, Commodity Code
 * Underlying 単位 = Country Number = 0, Market Code = 0, Instrument Group = 0, Modifier = 0, Commodity Code
 */
inline series_t Market(uint8_t country, uint8_t market){
	return {country, market, 0, 0, 0, 0, 0};
}

inline series_t Market(const series_t &series){
	return {series.country_c, series.market_c, 0, 0, 0, 0, 0};
}

inline series_t InstrumentType(uint8_t country, uint8_t market, uint8_t instrument){
	return {country, market, instrument, 0, 0, 0, 0};
}

inline series_t InstrumentType(const series_t &series){
	return {series.country_c, series.market_c, series.instrument_group_c, 0, 0, 0, 0};
}

inline series_t InstrumentClass(uint8_t country, uint8_t market, uint8_t instrument, uint16_t commodity){
	return {country, market, instrument, 0, commodity, 0, 0};
}

inline series_t InstrumentClass(const series_t &series){
	return {series.country_c, series.market_c, series.instrument_group_c, 0, series.commodity_n, 0, 0};
}

inline series_t Underlying(uint16_t commodity){
	return {0, 0, 0, 0, commodity, 0, 0};	/* 相場系 */
}

inline series_t Underlying(const series_t &series){
	return {0, 0, 0, 0, series.commodity_n, 0, 0};	/* 相場系 */
}

// omniapi.h
//
// grep "^}\s[:alnum:]*" omniapi.h 
//

// } omni_message;
// } omni_log_message;
// } omni_login_message;
// } omni_login_t;
// } omni_unsigned_num_t;
// } omni_signed_num_t;
// } omni_set_password_t;
// } omni_bw_item_t;
// } omni_bw_info_t;
// } infobj_t;
inline std::ostream& operator << (std::ostream &lhs, const infobj_t &rhs){
	return lhs << "infsrc: " << rhs.infsrc_n
		<< ", inftyp: " << rhs.inftyp_n
		<< ", brdcst: " << rhs.brdcst_x.central_module_c << rhs.brdcst_x.server_type_c << rhs.brdcst_x.transaction_number_n
		<< ", attrib: " << std::bitset<32>(rhs.attrib_x.general_x.no_use_u)
	;
}

// } auth_infobj_t;
inline std::ostream& operator << (std::ostream &lhs, const auth_infobj_t &rhs){
	return lhs << "infobj: " << rhs.infobj_x
		<< ", force: " << rhs.force_u
	;
}

// } new_subscr_t;
// } subscr_item_t;
// } subscribed_event_t;
// } show_subscr_list_t;
/*
inline std::ostream& operator << (std::ostream &lhs, const show_subscr_list_t &rhs){
	return lhs;
}
*/

// } set_event_list_t;
// } omni_tm_t; 
// } omni_time_info_t;


// omex_ose.h
//
// grep 'typedef\sstruct' omex_ose.h
//

// typedef struct series
inline std::ostream& operator << (std::ostream &lhs, const series_t &rhs){
	return lhs << (int)rhs.country_c
		<< "-" << (int)rhs.market_c
		<< "-" << (int)rhs.instrument_group_c
		<< "-" << (int)rhs.modifier_c
		<< "-" << rhs.commodity_n
		//<< "-" << rhs.expiration_date_n
		<< "-" << ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
			+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100)
			+ (rhs.expiration_date_n & 0b0000000000011111))
		<< "-" << rhs.strike_price_i
	;
}

inline string_t to_string(const series_t &rhs){
	stringstream_t ss;
	
	ss << rhs;
	return ss.str();
}

inline vector_t& operator << (vector_t &lhs, const series_t &rhs){
	lhs.push_back("series.country");
	lhs.push_back(to_string((int)rhs.country_c));
	lhs.push_back("series.market");
	lhs.push_back(to_string((int)rhs.market_c));
	lhs.push_back("series.instrument_group");
	lhs.push_back(to_string((int)rhs.instrument_group_c));
	lhs.push_back("series.modifier");
	lhs.push_back(to_string((int)rhs.modifier_c));
	lhs.push_back("series.commodity");
	lhs.push_back(to_string(rhs.commodity_n));
	
	lhs.push_back("series.expiration_date");
	int expiration_date_n  = ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
		+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100)
		+ (rhs.expiration_date_n & 0b0000000000011111))
	;
	lhs.push_back(to_string(expiration_date_n));
	
	lhs.push_back("series.strike_price");
	lhs.push_back(to_string(rhs.strike_price_i));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const series_t &rhs){
	lhs["series.country"] = to_string((int)rhs.country_c);
	lhs["series.market"] = to_string((int)rhs.market_c);
	lhs["series.instrument_group"] = to_string((int)rhs.instrument_group_c);
	lhs["series.modifier"] = to_string((int)rhs.modifier_c);
	lhs["series.commodity"] = to_string(rhs.commodity_n);
	
	int expiration_date_n  = ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
		+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100)
		+ (rhs.expiration_date_n & 0b0000000000011111))
	;
	lhs["series.expiration_date"] = to_string(expiration_date_n);
	
	lhs["series.strike_price"] = to_string(rhs.strike_price_i);
	
	return lhs;
}

// typedef struct transaction_type
inline std::ostream& operator << (std::ostream &lhs, const transaction_type_t &rhs){
	return lhs << rhs.central_module_c << rhs.server_type_c << rhs.transaction_number_n;
}

// typedef struct broadcast_type
inline std::ostream& operator << (std::ostream &lhs, const broadcast_type_t &rhs){
	return lhs << rhs.central_module_c << rhs.server_type_c << rhs.transaction_number_n;
}

// typedef struct trading_code
inline std::ostream& operator << (std::ostream &lhs, const trading_code_t &rhs){
	std::stringstream ss;
	for(int i = 0; i < (int)sizeof(rhs.country_id_s); i++){
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)rhs.country_id_s[i];
	}
	ss << "-";
	for(int i = 0; i < (int)sizeof(rhs.ex_customer_s); i++){
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)rhs.ex_customer_s[i];
	}
	ss << "-";
	for(int i = 0; i < (int)sizeof(rhs.user_id_s); i++){
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)rhs.user_id_s[i];
	}
	return lhs << ss.str();
	/*
	return lhs << "country_id: " << std::string(rhs.country_id_s, sizeof(rhs.country_id_s))
		<< ", ex_customer: " << std::string(rhs.ex_customer_s, sizeof(rhs.ex_customer_s))
		<< ", user_id: " << std::string(rhs.user_id_s, sizeof(rhs.user_id_s))
	;
	*/
}

inline string_t to_string(const trading_code_t &rhs){
	stringstream_t ss;
	for(int i = 0; i < (int)sizeof(rhs.country_id_s); i++){
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)rhs.country_id_s[i];
	}
	ss << "-";
	for(int i = 0; i < (int)sizeof(rhs.ex_customer_s); i++){
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)rhs.ex_customer_s[i];
	}
	ss << "-";
	for(int i = 0; i < (int)sizeof(rhs.user_id_s); i++){
		ss << std::hex << std::setw(2) << std::setfill('0') << (int)rhs.user_id_s[i];
	}
	return ss.str();
}


// typedef struct time_spec
inline std::ostream& operator << (std::ostream &lhs, const time_spec_t &rhs){
	return lhs << "{" << rhs.tv_sec << ", " << rhs.tv_nsec << "}";
}

// typedef struct transaction_type_low
// typedef struct transaction_type_high
// typedef struct series_fields_used
// typedef struct partition_low
inline std::ostream& operator << (std::ostream &lhs, const partition_low_t &rhs){
	return lhs << series_t{rhs.country_c, rhs.market_c, rhs.instrument_group_c, rhs.modifier_c, rhs.commodity_n, rhs.expiration_date_n, rhs.strike_price_i};
}

// typedef struct partition_high
inline std::ostream& operator << (std::ostream &lhs, const partition_high_t &rhs){
	return lhs << series_t{rhs.country_c, rhs.market_c, rhs.instrument_group_c, rhs.modifier_c, rhs.commodity_n, rhs.expiration_date_n, rhs.strike_price_i};
}

// typedef struct order_var
// typedef struct ex_user_code
// typedef struct give_up_member
// typedef struct party
// typedef struct old_series
// typedef struct new_series
// typedef struct da24
inline std::ostream& operator << (std::ostream &lhs, const da24_t &rhs){
	return lhs << "country: " << (int)rhs.country_c
		<< ", name_s: " << to_string(rhs.name_s)
		<< ", exchange_short: " << to_string(rhs.exchange_short_s)
		<< ", country_id: " << to_string(rhs.country_id_s)
		<< ", tz_exchange: " << to_string(rhs.tz_exchange_s)
		<< ", master_clh_id: " << to_string(rhs.master_clh_id_s)
		<< ", country: " << to_string(rhs.country_s)
		<< ", date_implementation: " << to_string(rhs.date_implementation_s)
	;
}

inline vector_t& operator << (vector_t &lhs, const da24_t &rhs){
	lhs.push_back("country");
	lhs.push_back(to_string((int)rhs.country_c));
	lhs.push_back("name");
	lhs.push_back(to_string(rhs.name_s));
	lhs.push_back("exchange_short");
	lhs.push_back(to_string(rhs.exchange_short_s));
	lhs.push_back("country_id");
	lhs.push_back(to_string(rhs.country_id_s));
	lhs.push_back("tz_exchange");
	lhs.push_back(to_string(rhs.tz_exchange_s));
	lhs.push_back("master_clh_id");
	lhs.push_back(to_string(rhs.master_clh_id_s));
	lhs.push_back("country_short");
	lhs.push_back(to_string(rhs.country_s));
	lhs.push_back("date_implementation");
	lhs.push_back(to_string(rhs.date_implementation_s));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const da24_t &rhs){
	lhs["country"] = to_string((int)rhs.country_c);
	lhs["name"] = to_string(rhs.name_s);
	lhs["exchange_short"] = to_string(rhs.exchange_short_s);
	lhs["country_id"] = to_string(rhs.country_id_s);
	lhs["tz_exchange"] = to_string(rhs.tz_exchange_s);
	lhs["master_clh_id"] = to_string(rhs.master_clh_id_s);
	lhs["country_short"] = to_string(rhs.country_s);
	lhs["date_implementation"] = to_string(rhs.date_implementation_s);
	
	return lhs;
}

// typedef struct ext_mass_quote_update
// typedef struct mass_quote_update
// typedef struct server_partition
// typedef struct order
// typedef struct stop_series
// typedef struct order_no_id
// typedef struct trd_rpt_cust
// typedef struct da53
// typedef struct originator_trading_code
// typedef struct trd_rpt_part
// typedef struct add_tm_combo_item
// typedef struct answer_at_the_money_item
// typedef struct answer_bi73_signals_sent_item
// typedef struct answer_bi7_signals_sent_item
inline std::ostream& operator << (std::ostream &lhs, const answer_bi7_signals_sent_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", info_type: " << rhs.info_type_i
		<< ", business_date: " << to_string(rhs.business_date_s)
		<< ", clearing_date: " << to_string(rhs.clearing_date_s)
		<< ", sent_date: " << to_string(rhs.sent_date_s)
		<< ", sent_time: " << to_string(rhs.sent_time_s)
		<< ", seq_num_srm: " << to_string(rhs.seq_num_srm_n)
	;
}

inline map_t& operator << (map_t &lhs, const answer_bi7_signals_sent_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["info_type"] = to_string(rhs.info_type_i);
	lhs["business_date"] = to_string(rhs.business_date_s);
	lhs["clearing_date"] = to_string(rhs.clearing_date_s);
	lhs["sent_date"] = to_string(rhs.sent_date_s);
	lhs["sent_time"] = to_string(rhs.sent_time_s);
	lhs["seq_num_srm"] = to_string(rhs.seq_num_srm_n);
	
	return lhs;
}

// typedef struct answer_broker_item
// typedef struct answer_central_group_item
// typedef struct answer_clearing_date_item
inline std::ostream& operator << (std::ostream &lhs, const answer_clearing_date_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", clearing_date: " << to_string(rhs.clearing_date_s)
		<< ", next_clearing_date: " << to_string(rhs.next_clearing_date_s)
		<< ", prev_clearing_date: " << to_string(rhs.prev_clearing_date_s)
		<< ", tra_cl_next_day: " << string_t(1, rhs.tra_cl_next_day_c)
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_clearing_date_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("clearing_date");
	lhs.push_back(to_string(rhs.clearing_date_s));
	lhs.push_back("next_clearing_date");
	lhs.push_back(to_string(rhs.next_clearing_date_s));
	lhs.push_back("prev_clearing_date");
	lhs.push_back(to_string(rhs.prev_clearing_date_s));
	lhs.push_back("tra_cl_next_day");
	lhs.push_back(string_t(1, rhs.tra_cl_next_day_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_clearing_date_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["clearing_date"] = to_string(rhs.clearing_date_s);
	lhs["next_clearing_date"] = to_string(rhs.next_clearing_date_s);
	lhs["prev_clearing_date"] = to_string(rhs.prev_clearing_date_s);
	lhs["tra_cl_next_day"] = string_t(1, rhs.tra_cl_next_day_c);
	
	return lhs;
}

// typedef struct answer_converted_series_item
// typedef struct answer_corp_action_da53_item
// typedef struct answer_currency_item
// typedef struct answer_deal_source_item
inline std::ostream& operator << (std::ostream &lhs, const answer_deal_source_item_t &rhs){
	return lhs << "ds_attribute: " << rhs.ds_attribute_q
		<< ", deal_source: " << rhs.deal_source_n
		<< ", desc_long: " << to_string(rhs.desc_long_s)
		<< ", desc_abbreviated: " << to_string(rhs.desc_abbreviated_s)
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_deal_source_item_t &rhs){
	lhs.push_back("ds_attribute");
	lhs.push_back(to_string(rhs.ds_attribute_q));
	lhs.push_back("deal_source");
	lhs.push_back(to_string(rhs.deal_source_n));
	lhs.push_back("desc_long");
	lhs.push_back(to_string(rhs.desc_long_s));
	lhs.push_back("desc_abbreviated");
	lhs.push_back(to_string(rhs.desc_abbreviated_s));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_deal_source_item_t &rhs){
	lhs["ds_attribute"] = to_string(rhs.ds_attribute_q);
	lhs["deal_source"] = to_string(rhs.deal_source_n);
	lhs["desc_long"] = to_string(rhs.desc_long_s);
	lhs["desc_abbreviated"] = to_string(rhs.desc_abbreviated_s);
	
	return lhs;
}

// typedef struct answer_exchange_da24_item
// typedef struct answer_ext_mass_quote_update_item
// typedef struct answer_instrument_item
inline std::ostream& operator << (std::ostream &lhs, const answer_instrument_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", min_show_vol: " << rhs.min_show_vol_u
		<< ", hidden_vol_meth: " << rhs.hidden_vol_meth_n
		<< ", pub_inf_id: " << rhs.pub_inf_id_n
		<< ", int_id: " << to_string(rhs.int_id_s)
		<< ", name: " << to_string(rhs.name_s)
		<< ", maintain_positions: " << (int)rhs.maintain_positions_c
		<< ", traded: " << (int)rhs.traded_c
		<< ", post_trade_proc: " << (int)rhs.post_trade_proc_c
		<< ", pos_handling: " << (int)rhs.pos_handling_c
		<< ", directed_trade_information: " << (int)rhs.directed_trade_information_c
		<< ", public_deal_information: " << (int)rhs.public_deal_information_c
		<< ", pricing_method: " << (int)rhs.pricing_method_c
		<< ", settlement_type: " << (int)rhs.settlement_type_c
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_instrument_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("min_show_vol");
	lhs.push_back(to_string(rhs.min_show_vol_u));
	lhs.push_back("hidden_vol_meth");
	lhs.push_back(to_string(rhs.hidden_vol_meth_n));
	lhs.push_back("pub_inf_id");
	lhs.push_back(to_string(rhs.pub_inf_id_n));
	lhs.push_back("int_id");
	lhs.push_back(to_string(rhs.int_id_s));
	lhs.push_back("name");
	lhs.push_back(to_string(rhs.name_s));
	lhs.push_back("maintain_positions");
	lhs.push_back(to_string((int)rhs.maintain_positions_c));
	lhs.push_back("traded");
	lhs.push_back(to_string((int)rhs.traded_c));
	lhs.push_back("post_trade_proc");
	lhs.push_back(to_string((int)rhs.post_trade_proc_c));
	lhs.push_back("pos_handling");
	lhs.push_back(to_string((int)rhs.pos_handling_c));
	lhs.push_back("directed_trade_information");
	lhs.push_back(to_string((int)rhs.directed_trade_information_c));
	lhs.push_back("public_deal_information");
	lhs.push_back(to_string((int)rhs.public_deal_information_c));
	lhs.push_back("pricing_method");
	lhs.push_back(to_string((int)rhs.pricing_method_c));
	lhs.push_back("settlement_type");
	lhs.push_back(to_string((int)rhs.settlement_type_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_instrument_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["min_show_vol"] = to_string(rhs.min_show_vol_u);
	lhs["hidden_vol_meth"] = to_string(rhs.hidden_vol_meth_n);
	lhs["pub_inf_id"] = to_string(rhs.pub_inf_id_n);
	lhs["int_id"] = to_string(rhs.int_id_s);
	lhs["name"] = to_string(rhs.name_s);
	lhs["maintain_positions"] = to_string((int)rhs.maintain_positions_c);
	lhs["traded"] = to_string((int)rhs.traded_c);
	lhs["post_trade_proc"] = to_string((int)rhs.post_trade_proc_c);
	lhs["pos_handling"] = to_string((int)rhs.pos_handling_c);
	lhs["directed_trade_information"] = to_string((int)rhs.directed_trade_information_c);
	lhs["public_deal_information"] = to_string((int)rhs.public_deal_information_c);
	lhs["pricing_method"] = to_string((int)rhs.pricing_method_c);
	lhs["settlement_type"] = to_string((int)rhs.settlement_type_c);
	
	return lhs;
}

// typedef struct answer_instrument_group_item
inline std::ostream& operator << (std::ostream &lhs, const answer_instrument_group_item_t &rhs){
	return lhs << "instrument_group: " << (int)rhs.instrument_group_c
		<< ", name: " << to_string(rhs.name_s)
		<< ", ing_id: " << to_string(rhs.ing_id_s)
		<< ", group_type: " << (int)rhs.group_type_c
		<< ", tailor_made: " << (int)rhs.tailor_made_c
		<< ", option_type: " << (int)rhs.option_type_c
		<< ", option_style: " << (int)rhs.option_style_c
		<< ", warrant: " << (int)rhs.warrant_c
		<< ", repo_type: " << (int)rhs.repo_type_c
		<< ", buy_sell_back: " << (int)rhs.buy_sell_back_c
		<< ", future_styled: " << (int)rhs.future_styled_c
		<< ", is_exclusive_opening_sell: " << (int)rhs.is_exclusive_opening_sell_c
		<< ", knock_variant: " << (int)rhs.knock_variant_c
		<< ", binary_variant: " << (int)rhs.binary_variant_c
		<< ", option_variant: " << (int)rhs.option_variant_c
		<< ", physical_delivery: " << (int)rhs.physical_delivery_c
		<< ", forward_style: " << (int)rhs.forward_style_c
		<< ", swap_style: " << (int)rhs.swap_style_c
		<< ", maturity: " << (int)rhs.maturity_c
		<< ", group_short_name: " << to_string(rhs.group_short_name_s)
		<< ", overnight_index_swap: " << (int)rhs.overnight_index_swap_c
	;
}

inline vector_t& operator << (vector_t& lhs, const answer_instrument_group_item_t &rhs){
	lhs.push_back("instrument_group");
	lhs.push_back(to_string((int)rhs.instrument_group_c));
	lhs.push_back("name");
	lhs.push_back(to_string(rhs.name_s));
	lhs.push_back("ing_id");
	lhs.push_back(to_string(rhs.ing_id_s));
	lhs.push_back("group_type");
	lhs.push_back(to_string((int)rhs.group_type_c));
	lhs.push_back("tailor_made");
	lhs.push_back(to_string((int)rhs.tailor_made_c));
	lhs.push_back("option_type");
	lhs.push_back(to_string((int)rhs.option_type_c));
	lhs.push_back("option_style");
	lhs.push_back(to_string((int)rhs.option_style_c));
	lhs.push_back("warrant");
	lhs.push_back(to_string((int)rhs.warrant_c));
	lhs.push_back("repo_type");
	lhs.push_back(to_string((int)rhs.repo_type_c));
	lhs.push_back("buy_sell_back");
	lhs.push_back(to_string((int)rhs.buy_sell_back_c));
	lhs.push_back("future_styled");
	lhs.push_back(to_string((int)rhs.future_styled_c));
	lhs.push_back("is_exclusive_opening_sell");
	lhs.push_back(to_string((int)rhs.is_exclusive_opening_sell_c));
	lhs.push_back("knock_variant");
	lhs.push_back(to_string((int)rhs.knock_variant_c));
	lhs.push_back("binary_variant");
	lhs.push_back(to_string((int)rhs.binary_variant_c));
	lhs.push_back("option_variant");
	lhs.push_back(to_string((int)rhs.option_variant_c));
	lhs.push_back("physical_delivery");
	lhs.push_back(to_string((int)rhs.physical_delivery_c));
	lhs.push_back("forward_style");
	lhs.push_back(to_string((int)rhs.forward_style_c));
	lhs.push_back("swap_style");
	lhs.push_back(to_string((int)rhs.swap_style_c));
	lhs.push_back("maturity");
	lhs.push_back(to_string((int)rhs.maturity_c));
	lhs.push_back("group_short_name");
	lhs.push_back(to_string(rhs.group_short_name_s));
	lhs.push_back("overnight_index_swap");
	lhs.push_back(to_string((int)rhs.overnight_index_swap_c));
	
	return lhs;
}

inline map_t& operator << (map_t& lhs, const answer_instrument_group_item_t &rhs){
	lhs["instrument_group"] = to_string((int)rhs.instrument_group_c);
	lhs["name"] = to_string(rhs.name_s);
	lhs["ing_id"] = to_string(rhs.ing_id_s);
	lhs["group_type"] = to_string((int)rhs.group_type_c);
	lhs["tailor_made"] = to_string((int)rhs.tailor_made_c);
	lhs["option_type"] = to_string((int)rhs.option_type_c);
	lhs["option_style"] = to_string((int)rhs.option_style_c);
	lhs["warrant"] = to_string((int)rhs.warrant_c);
	lhs["repo_type"] = to_string((int)rhs.repo_type_c);
	lhs["buy_sell_back"] = to_string((int)rhs.buy_sell_back_c);
	lhs["future_styled"] = to_string((int)rhs.future_styled_c);
	lhs["is_exclusive_opening_sell"] = to_string((int)rhs.is_exclusive_opening_sell_c);
	lhs["knock_variant"] = to_string((int)rhs.knock_variant_c);
	lhs["binary_variant"] = to_string((int)rhs.binary_variant_c);
	lhs["option_variant"] = to_string((int)rhs.option_variant_c);
	lhs["physical_delivery"] = to_string((int)rhs.physical_delivery_c);
	lhs["forward_style"] = to_string((int)rhs.forward_style_c);
	lhs["swap_style"] = to_string((int)rhs.swap_style_c);
	lhs["maturity"] = to_string((int)rhs.maturity_c);
	lhs["group_short_name"] = to_string(rhs.group_short_name_s);
	lhs["overnight_index_swap"] = to_string((int)rhs.overnight_index_swap_c);
	
	return lhs;
}

// typedef struct answer_instrument_status_item
// typedef struct answer_limit_item
inline std::ostream& operator << (std::ostream &lhs, const answer_limit_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", upper_limit: " << rhs.upper_limit_i
		<< ", lower_limit: " << rhs.lower_limit_i
		<< ", reference_premium: " << rhs.reference_premium_i
		<< ", price_source_rule: " << rhs.price_source_rule_n
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_limit_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("upper_limit");
	lhs.push_back(isNoValue(rhs.upper_limit_i) ? EMPTY : to_string(rhs.upper_limit_i));
	lhs.push_back("lower_limit");
	lhs.push_back(isNoValue(rhs.lower_limit_i) ? EMPTY : to_string(rhs.lower_limit_i));
	lhs.push_back("reference_premium");
	lhs.push_back(isNoValue(rhs.reference_premium_i) ? EMPTY : to_string(rhs.reference_premium_i));
	lhs.push_back("price_source_rule");
	lhs.push_back(to_string(rhs.price_source_rule_n));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_limit_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["upper_limit"] = isNoValue(rhs.upper_limit_i) ? EMPTY : to_string(rhs.upper_limit_i);
	lhs["lower_limit"] = isNoValue(rhs.lower_limit_i) ? EMPTY : to_string(rhs.lower_limit_i);
	lhs["reference_premium"] = isNoValue(rhs.reference_premium_i) ? EMPTY : to_string(rhs.reference_premium_i);
	lhs["price_source_rule"] = to_string(rhs.price_source_rule_n);
	
	return lhs;
}


// typedef struct answer_market_item
inline std::ostream& operator << (std::ostream &lhs, const answer_market_item_t &rhs){
	return lhs << "normal_trading_days: " << std::bitset<16>(rhs.normal_trading_days_n)
		<< ", normal_settl_days: " << std::bitset<16>(rhs.normal_settl_days_n)
		<< ", normal_clearing_days: " << std::bitset<16>(rhs.normal_clearing_days_n)
		<< ", country: " << (int)rhs.country_c
		<< ", market: " << (int)rhs.market_c
		<< ", name: " << to_string(rhs.name_s)
		<< ", mar_id: " << to_string(rhs.mar_id_s)
		<< ", market_type: " << (int)rhs.market_type_c
		<< ", index_market: " << (int)rhs.index_market_c
		<< ", bic_code: " << to_string(rhs.bic_code_s)
		<< ", mic_code: " << to_string(rhs.mic_code_s)
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_market_item_t &rhs){
	lhs.push_back("normal_trading_days");
	std::bitset<16> ntd(rhs.normal_trading_days_n);
	lhs.push_back(ntd.to_string().c_str());
	lhs.push_back("normal_settl_days");
	std::bitset<16> nsd(rhs.normal_settl_days_n);
	lhs.push_back(nsd.to_string().c_str());
	lhs.push_back("normal_clearing_days");
	std::bitset<16> ncd(rhs.normal_clearing_days_n);
	lhs.push_back(ncd.to_string().c_str());
	lhs.push_back("country");
	lhs.push_back(to_string((int)rhs.country_c));
	lhs.push_back("market");
	lhs.push_back(to_string((int)rhs.market_c));
	lhs.push_back("name");
	lhs.push_back(to_string(rhs.name_s));
	lhs.push_back("mar_id");
	lhs.push_back(to_string(rhs.mar_id_s));
	lhs.push_back("market_type");
	lhs.push_back(to_string((int)rhs.market_type_c));
	lhs.push_back("index_market");
	lhs.push_back(to_string((int)rhs.index_market_c));
	lhs.push_back("bic_code");
	lhs.push_back(to_string(rhs.bic_code_s));
	lhs.push_back("mic_code");
	lhs.push_back(to_string(rhs.mic_code_s));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_market_item_t &rhs){
	std::bitset<16> ntd(rhs.normal_trading_days_n);
	lhs["normal_trading_days"] = ntd.to_string();
	std::bitset<16> nsd(rhs.normal_settl_days_n);
	lhs["normal_settl_days"] = nsd.to_string();
	std::bitset<16> ncd(rhs.normal_clearing_days_n);
	lhs["normal_clearing_days"] = ncd.to_string();
	lhs["country"] = to_string((int)rhs.country_c);
	lhs["market"] = to_string((int)rhs.market_c);
	lhs["name"] = to_string(rhs.name_s);
	lhs["mar_id"] = to_string(rhs.mar_id_s);
	lhs["market_type"] = to_string((int)rhs.market_type_c);
	lhs["index_market"] = to_string((int)rhs.index_market_c);
	lhs["bic_code"] = to_string(rhs.bic_code_s);
	lhs["mic_code"] = to_string(rhs.mic_code_s);
	
	return lhs;
}


// typedef struct answer_mass_quote_update_item
// typedef struct answer_mm_protection_item
// typedef struct answer_non_trading_days_item
inline std::ostream& operator << (std::ostream &lhs, const answer_non_trading_days_item_t &rhs){
	return lhs << "country: " << (int)rhs.country_c
		<< ", market: " << (int)rhs.market_c
		<< ", date_non_trading: " << to_string(rhs.date_non_trading_s)
		<< ", closed_for_trading: " << (int)rhs.closed_for_trading_c
		<< ", closed_for_settlement: " << (int)rhs.closed_for_settlement_c
		<< ", closed_for_clearing: " << (int)rhs.closed_for_clearing_c
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_non_trading_days_item_t &rhs){
	lhs.push_back("country");
	lhs.push_back(to_string((int)rhs.country_c));
	lhs.push_back("market");
	lhs.push_back(to_string((int)rhs.market_c));
	lhs.push_back("date_non_trading");
	lhs.push_back(to_string(rhs.date_non_trading_s));
	lhs.push_back("closed_for_trading");
	lhs.push_back(to_string((int)rhs.closed_for_trading_c));
	lhs.push_back("closed_for_settlement");
	lhs.push_back(to_string((int)rhs.closed_for_settlement_c));
	lhs.push_back("closed_for_clearing");
	lhs.push_back(to_string((int)rhs.closed_for_clearing_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_non_trading_days_item_t &rhs){
	lhs["country"] = to_string((int)rhs.country_c);
	lhs["market"] = to_string((int)rhs.market_c);
	lhs["date_non_trading"] = to_string(rhs.date_non_trading_s);
	lhs["closed_for_trading"] = to_string((int)rhs.closed_for_trading_c);
	lhs["closed_for_settlement"] = to_string((int)rhs.closed_for_settlement_c);
	lhs["closed_for_clearing"] = to_string((int)rhs.closed_for_clearing_c);
	
	return lhs;
}


// typedef struct answer_partition_item
// typedef struct answer_prel_settlement_item
// typedef struct answer_price_vola_settl_item
inline std::ostream& operator << (std::ostream &lhs, const answer_price_vola_settl_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", last_price: " << rhs.last_price_i
		<< ", settle_price: " << rhs.settle_price_i
		<< ", actual_vol: " << rhs.actual_vol_i
		<< ", theo_price: " << rhs.theo_price_i
		<< ", current_vwv: " << rhs.current_vwv_i
		<< ", calc_vwv: " << rhs.calc_vwv_i
		<< ", prev_vwv: " << rhs.prev_vwv_i
		<< ", risk_free_rate: " << rhs.risk_free_rate_i
		<< ", ulg_price: " << rhs.ulg_price_i
		<< ", dividend_yield: " << rhs.dividend_yield_i
		<< ", dividend_sum: " << rhs.dividend_sum_i
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_price_vola_settl_item_t &rhs){
	lhs << rhs.series;
	
	lhs.push_back("last_price");
	lhs.push_back(isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i));
	lhs.push_back("settle_price");
	lhs.push_back(isNoValue(rhs.settle_price_i) ? EMPTY : to_string(rhs.settle_price_i));
	lhs.push_back("actual_vol");
	lhs.push_back(isNoValue(rhs.actual_vol_i) ? EMPTY : to_string(rhs.actual_vol_i));
	lhs.push_back("theo_price");
	lhs.push_back(isNoValue(rhs.theo_price_i) ? EMPTY : to_string(rhs.theo_price_i));
	lhs.push_back("current_vwv");
	lhs.push_back(isNoValue(rhs.current_vwv_i) ? EMPTY : to_string(rhs.current_vwv_i));
	lhs.push_back("calc_vwv");
	lhs.push_back(isNoValue(rhs.calc_vwv_i) ? EMPTY : to_string(rhs.calc_vwv_i));
	lhs.push_back("prev_vwv");
	lhs.push_back(isNoValue(rhs.prev_vwv_i) ? EMPTY : to_string(rhs.prev_vwv_i));
	lhs.push_back("risk_free_rate");
	lhs.push_back(isNoValue(rhs.risk_free_rate_i) ? EMPTY : to_string(rhs.risk_free_rate_i));
	lhs.push_back("ulg_price");
	lhs.push_back(isNoValue(rhs.ulg_price_i) ? EMPTY : to_string(rhs.ulg_price_i));
	lhs.push_back("dividend_yield");
	lhs.push_back(isNoValue(rhs.dividend_yield_i) ? EMPTY : to_string(rhs.dividend_yield_i));
	lhs.push_back("dividend_sum");
	lhs.push_back(isNoValue(rhs.dividend_sum_i) ? EMPTY : to_string(rhs.dividend_sum_i));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_price_vola_settl_item_t &rhs){
	lhs << rhs.series;
	
	lhs["last_price"] = isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i);
	lhs["settle_price"] = isNoValue(rhs.settle_price_i) ? EMPTY : to_string(rhs.settle_price_i);
	lhs["actual_vol"] = isNoValue(rhs.actual_vol_i) ? EMPTY : to_string(rhs.actual_vol_i);
	lhs["theo_price"] = isNoValue(rhs.theo_price_i) ? EMPTY : to_string(rhs.theo_price_i);
	lhs["current_vwv"] = isNoValue(rhs.current_vwv_i) ? EMPTY : to_string(rhs.current_vwv_i);
	lhs["calc_vwv"] = isNoValue(rhs.calc_vwv_i) ? EMPTY : to_string(rhs.calc_vwv_i);
	lhs["prev_vwv"] = isNoValue(rhs.prev_vwv_i) ? EMPTY : to_string(rhs.prev_vwv_i);
	lhs["risk_free_rate"] = isNoValue(rhs.risk_free_rate_i) ? EMPTY : to_string(rhs.risk_free_rate_i);
	lhs["ulg_price"] = isNoValue(rhs.ulg_price_i) ? EMPTY : to_string(rhs.ulg_price_i);
	lhs["dividend_yield"] = isNoValue(rhs.dividend_yield_i) ? EMPTY : to_string(rhs.dividend_yield_i);
	lhs["dividend_sum"] = isNoValue(rhs.dividend_sum_i) ? EMPTY : to_string(rhs.dividend_sum_i);
	
	return lhs;
}


// typedef struct answer_ref_price_trans_item
inline std::ostream& operator << (std::ostream &lhs, const answer_ref_price_trans_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", reference_price: " << rhs.reference_price_i
		<< ", reserved: " << rhs.reserved_i
		<< ", date_and_time: " << to_string(rhs.date_and_time_s)
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_ref_price_trans_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("reference_price");
	lhs.push_back(to_string(rhs.reference_price_i));
	lhs.push_back("reserved");
	lhs.push_back(to_string(rhs.reserved_i));
	lhs.push_back("date_and_time");
	lhs.push_back(to_string(rhs.date_and_time_s));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_ref_price_trans_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["reference_price"] = to_string(rhs.reference_price_i);
	lhs["reserved"] = to_string(rhs.reserved_i);
	lhs["date_and_time"] = to_string(rhs.date_and_time_s);
	
	return lhs;
}


// typedef struct answer_state_type_item
// typedef struct answer_stop_order_item
// typedef struct series_next
inline std::ostream& operator << (std::ostream &lhs, const series_next_t &rhs){
	return lhs << (int)rhs.country_c
		<< "-" << (int)rhs.market_c
		<< "-" << (int)rhs.instrument_group_c
		<< "-" << (int)rhs.modifier_c
		<< "-" << rhs.commodity_n
		<< "-" << rhs.expiration_date_n
		<< "-" << rhs.strike_price_i
	;
}

// typedef struct answer_tot_equil_prices_item
// typedef struct answer_tot_ob_item
// typedef struct answer_tot_ob_id_item
// typedef struct answer_tot_order_item
// typedef struct answer_trade_report_types_item
// typedef struct answer_trade_statistics_item
inline std::ostream& operator << (std::ostream &lhs, const answer_trade_statistics_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", bid_premium: " << rhs.bid_premium_i
		<< ", ask_premium: " << rhs.ask_premium_i
		<< ", opening_price: " << rhs.opening_price_i
		<< ", settle_price: " << rhs.settle_price_i
		<< ", last_price: " << rhs.last_price_i
		<< ", high_price: " << rhs.high_price_i
		<< ", low_price: " << rhs.low_price_i
		<< ", volume_today: " << rhs.volume_today_i
		<< ", volume_yesterday: " << rhs.volume_yesterday_i
		<< ", turnaround_yesterday: " << rhs.turnaround_yesterday_u
		<< ", turnaround_today: " << rhs.turnaround_today_u
		<< ", open_balance: " << rhs.open_balance_u
		<< ", revised_open_balance: " << rhs.revised_open_balance_u
		<< ", volatility: " << rhs.volatility_i
		<< ", underlying_price: " << rhs.underlying_price_i
		<< ", corr_opening_price: " << rhs.corr_opening_price_i
		<< ", corr_high_price: " << rhs.corr_high_price_i
		<< ", corr_low_price: " << rhs.corr_low_price_i
		<< ", corr_last_price: " << rhs.corr_last_price_i
		<< ", bid_theo: " << (int)rhs.bid_theo_c
		<< ", ask_theo: " << (int)rhs.ask_theo_c
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_trade_statistics_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("bid_premium");
	lhs.push_back(isNoValue(rhs.bid_premium_i) ? EMPTY : to_string(rhs.bid_premium_i));
	lhs.push_back("ask_premium");
	lhs.push_back(isNoValue(rhs.ask_premium_i) ? EMPTY : to_string(rhs.ask_premium_i));
	lhs.push_back("opening_price");
	lhs.push_back(isNoValue(rhs.opening_price_i) ? EMPTY : to_string(rhs.opening_price_i));
	lhs.push_back("settle_price");
	lhs.push_back(isNoValue(rhs.settle_price_i) ? EMPTY : to_string(rhs.settle_price_i));
	lhs.push_back("last_price");
	lhs.push_back(isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i));
	lhs.push_back("high_price");
	lhs.push_back(isNoValue(rhs.high_price_i) ? EMPTY : to_string(rhs.high_price_i));
	lhs.push_back("low_price");
	lhs.push_back(isNoValue(rhs.low_price_i) ? EMPTY : to_string(rhs.low_price_i));
	lhs.push_back("volume_today");
	lhs.push_back(to_string(rhs.volume_today_i));
	lhs.push_back("volume_yesterday");
	lhs.push_back(to_string(rhs.volume_yesterday_i));
	lhs.push_back("turnaround_yesterday");
	lhs.push_back(to_string(rhs.turnaround_yesterday_u));
	lhs.push_back("turnaround_today");
	lhs.push_back(to_string(rhs.turnaround_today_u));
	lhs.push_back("open_balance");
	lhs.push_back(to_string(rhs.open_balance_u));
	lhs.push_back("revised_open_balance");
	lhs.push_back(to_string(rhs.revised_open_balance_u));
	lhs.push_back("volatility");
	lhs.push_back(isNoValue(rhs.volatility_i) ? EMPTY : to_string(rhs.volatility_i));
	lhs.push_back("underlying_price");
	lhs.push_back(isNoValue(rhs.underlying_price_i) ? EMPTY : to_string(rhs.underlying_price_i));
	lhs.push_back("corr_opening_price");
	lhs.push_back(isNoValue(rhs.corr_opening_price_i) ? EMPTY : to_string(rhs.corr_opening_price_i));
	lhs.push_back("corr_high_price");
	lhs.push_back(isNoValue(rhs.corr_high_price_i) ? EMPTY : to_string(rhs.corr_high_price_i));
	lhs.push_back("corr_low_price");
	lhs.push_back(isNoValue(rhs.corr_low_price_i) ? EMPTY : to_string(rhs.corr_low_price_i));
	lhs.push_back("corr_last_price");
	lhs.push_back(isNoValue(rhs.corr_last_price_i) ? EMPTY : to_string(rhs.corr_last_price_i));
	lhs.push_back("bid_theo");
	lhs.push_back(to_string((int)rhs.bid_theo_c));
	lhs.push_back("ask_theo");
	lhs.push_back(to_string((int)rhs.ask_theo_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const answer_trade_statistics_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["bid_premium"] = isNoValue(rhs.bid_premium_i) ? EMPTY : to_string(rhs.bid_premium_i);
	lhs["ask_premium"] = isNoValue(rhs.ask_premium_i) ? EMPTY : to_string(rhs.ask_premium_i);
	lhs["opening_price"] = isNoValue(rhs.opening_price_i) ? EMPTY : to_string(rhs.opening_price_i);
	lhs["settle_price"] = isNoValue(rhs.settle_price_i) ? EMPTY : to_string(rhs.settle_price_i);
	lhs["last_price"] = isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i);
	lhs["high_price"] = isNoValue(rhs.high_price_i) ? EMPTY : to_string(rhs.high_price_i);
	lhs["low_price"] = isNoValue(rhs.low_price_i) ? EMPTY : to_string(rhs.low_price_i);
	lhs["volume_today"] = to_string(rhs.volume_today_i);
	lhs["volume_yesterday"] = to_string(rhs.volume_yesterday_i);
	lhs["turnaround_yesterday"] = to_string(rhs.turnaround_yesterday_u);
	lhs["turnaround_today"] = to_string(rhs.turnaround_today_u);
	lhs["open_balance"] = to_string(rhs.open_balance_u);
	lhs["revised_open_balance"] = to_string(rhs.revised_open_balance_u);
	lhs["volatility"] = isNoValue(rhs.volatility_i) ? EMPTY : to_string(rhs.volatility_i);
	lhs["underlying_price"] = isNoValue(rhs.underlying_price_i) ? EMPTY : to_string(rhs.underlying_price_i);
	lhs["corr_opening_price"] = isNoValue(rhs.corr_opening_price_i) ? EMPTY : to_string(rhs.corr_opening_price_i);
	lhs["corr_high_price"] = isNoValue(rhs.corr_high_price_i) ? EMPTY : to_string(rhs.corr_high_price_i);
	lhs["corr_low_price"] = isNoValue(rhs.corr_low_price_i) ? EMPTY : to_string(rhs.corr_low_price_i);
	lhs["corr_last_price"] = isNoValue(rhs.corr_last_price_i) ? EMPTY : to_string(rhs.corr_last_price_i);
	lhs["bid_theo"] = to_string((int)rhs.bid_theo_c);
	lhs["ask_theo"] = to_string((int)rhs.ask_theo_c);
	
	return lhs;
}


// typedef struct answer_trading_state_item
inline std::ostream& operator << (std::ostream &lhs, const answer_trading_state_item_t &rhs){
	return lhs << "state_name: " << to_string(rhs.state_name_s)
		<< ", state_number: " << rhs.state_number_n
		<< ", iss_def_warning_interval: " << rhs.iss_def_warning_interval_n
		<< ", iss_def_num_of_warnings: " << rhs.iss_def_num_of_warnings_n
		<< ", state_type_number: " << rhs.state_type_number_n
		<< ", continues_matching: " << (int)rhs.continues_matching_c
		<< ", trading_end: " << (int)rhs.trading_end_c
		<< ", price_quotation_required: " << (int)rhs.price_quotation_required_c
		<< ", market_orders_allowed: " << (int)rhs.market_orders_allowed_c
		<< ", fill_or_kill_allowed: " << (int)rhs.fill_or_kill_allowed_c
		<< ", fill_and_kill_allowed: " << (int)rhs.fill_and_kill_allowed_c
		<< ", edited_ob_changes_avail: " << (int)rhs.edited_ob_changes_avail_c
		<< ", ob_changes_avail: " << (int)rhs.ob_changes_avail_c
		<< ", end_of_clearing_day: " << (int)rhs.end_of_clearing_day_c
		<< ", state_priority: " << (int)rhs.state_priority_c
		<< ", fill_and_store: " << (int)rhs.fill_and_store_c
		<< ", all_or_none: " << (int)rhs.all_or_none_c
		<< ", imb_orders_allwd: " << (int)rhs.imb_orders_allwd_c
		<< ", mtl_orders_rlot_allwd: " << (int)rhs.mtl_orders_rlot_allwd_c
		<< ", allow_hidd_aggr: " << (int)rhs.allow_hidd_aggr_c
		<< ", best_limit: " << (int)rhs.best_limit_c
		<< ", market_bid: " << (int)rhs.market_bid_c
		<< ", price_stabilization: " << (int)rhs.price_stabilization_c
		<< ", short_sell: " << (int)rhs.short_sell_c
		<< ", allow_cp_mar: " << (int)rhs.allow_cp_mar_c
		<< ", allow_cp_lim: " << (int)rhs.allow_cp_lim_c
		<< ", allow_undisclosed_qty: " << (int)rhs.allow_undisclosed_qty_c
		<< ", sso_orders_allowed: " << (int)rhs.sso_orders_allowed_c
		<< ", stop_orders_allowed: " << (int)rhs.stop_orders_allowed_c
		<< ", good_till_session: " << (int)rhs.good_till_session_c
		<< ", priority_ranking: " << (int)rhs.priority_ranking_c
		<< ", fix_state_number: " << (int)rhs.fix_state_number_c
	;
}

inline vector_t& operator << (vector_t &lhs, const answer_trading_state_item_t &rhs){
	lhs.push_back("state_name");
	lhs.push_back(to_string(rhs.state_name_s));
	lhs.push_back("state_number");
	lhs.push_back(to_string(rhs.state_number_n));
	lhs.push_back("iss_def_warning_interval");
	lhs.push_back(to_string(rhs.iss_def_warning_interval_n));
	lhs.push_back("iss_def_num_of_warnings");
	lhs.push_back(to_string(rhs.iss_def_num_of_warnings_n));
	lhs.push_back("state_type_number");
	lhs.push_back(to_string(rhs.state_type_number_n));
	lhs.push_back("continues_matching");
	lhs.push_back(to_string((int)rhs.continues_matching_c));
	lhs.push_back("trading_end");
	lhs.push_back(to_string((int)rhs.trading_end_c));
	lhs.push_back("price_quotation_required");
	lhs.push_back(to_string((int)rhs.price_quotation_required_c));
	lhs.push_back("market_orders_allowed");
	lhs.push_back(to_string((int)rhs.market_orders_allowed_c));
	lhs.push_back("fill_or_kill_allowed");
	lhs.push_back(to_string((int)rhs.fill_or_kill_allowed_c));
	lhs.push_back("fill_and_kill_allowed");
	lhs.push_back(to_string((int)rhs.fill_and_kill_allowed_c));
	lhs.push_back("edited_ob_changes_avail");
	lhs.push_back(to_string((int)rhs.edited_ob_changes_avail_c));
	lhs.push_back("ob_changes_avail");
	lhs.push_back(to_string((int)rhs.ob_changes_avail_c));
	lhs.push_back("end_of_clearing_day");
	lhs.push_back(to_string((int)rhs.end_of_clearing_day_c));
	lhs.push_back("state_priority");
	lhs.push_back(to_string((int)rhs.state_priority_c));
	lhs.push_back("fill_and_store");
	lhs.push_back(to_string((int)rhs.fill_and_store_c));
	lhs.push_back("all_or_none");
	lhs.push_back(to_string((int)rhs.all_or_none_c));
	lhs.push_back("imb_orders_allwd");
	lhs.push_back(to_string((int)rhs.imb_orders_allwd_c));
	lhs.push_back("mtl_orders_rlot_allwd");
	lhs.push_back(to_string((int)rhs.mtl_orders_rlot_allwd_c));
	lhs.push_back("allow_hidd_aggr");
	lhs.push_back(to_string((int)rhs.allow_hidd_aggr_c));
	lhs.push_back("best_limit");
	lhs.push_back(to_string((int)rhs.best_limit_c));
	lhs.push_back("market_bid");
	lhs.push_back(to_string((int)rhs.market_bid_c));
	lhs.push_back("price_stabilization");
	lhs.push_back(to_string((int)rhs.price_stabilization_c));
	lhs.push_back("short_sell");
	lhs.push_back(to_string((int)rhs.short_sell_c));
	lhs.push_back("allow_cp_mar");
	lhs.push_back(to_string((int)rhs.allow_cp_mar_c));
	lhs.push_back("allow_cp_lim");
	lhs.push_back(to_string((int)rhs.allow_cp_lim_c));
	lhs.push_back("allow_undisclosed_qty");
	lhs.push_back(to_string((int)rhs.allow_undisclosed_qty_c));
	lhs.push_back("sso_orders_allowed");
	lhs.push_back(to_string((int)rhs.sso_orders_allowed_c));
	lhs.push_back("stop_orders_allowed");
	lhs.push_back(to_string((int)rhs.stop_orders_allowed_c));
	lhs.push_back("good_till_session");
	lhs.push_back(to_string((int)rhs.good_till_session_c));
	lhs.push_back("priority_ranking");
	lhs.push_back(to_string((int)rhs.priority_ranking_c));
	lhs.push_back("fix_state_number");
	lhs.push_back(to_string((int)rhs.fix_state_number_c));
	
	return lhs;
}

inline map_t& operator << (map_t&lhs, const answer_trading_state_item_t &rhs){
	lhs["state_name"] = to_string(rhs.state_name_s);
	lhs["state_number"] = to_string(rhs.state_number_n);
	lhs["iss_def_warning_interval"] = to_string(rhs.iss_def_warning_interval_n);
	lhs["iss_def_num_of_warnings"] = to_string(rhs.iss_def_num_of_warnings_n);
	lhs["state_type_number"] = to_string(rhs.state_type_number_n);
	lhs["continues_matching"] = to_string((int)rhs.continues_matching_c);
	lhs["trading_end"] = to_string((int)rhs.trading_end_c);
	lhs["price_quotation_required"] = to_string((int)rhs.price_quotation_required_c);
	lhs["market_orders_allowed"] = to_string((int)rhs.market_orders_allowed_c);
	lhs["fill_or_kill_allowed"] = to_string((int)rhs.fill_or_kill_allowed_c);
	lhs["fill_and_kill_allowed"] = to_string((int)rhs.fill_and_kill_allowed_c);
	lhs["edited_ob_changes_avail"] = to_string((int)rhs.edited_ob_changes_avail_c);
	lhs["ob_changes_avail"] = to_string((int)rhs.ob_changes_avail_c);
	lhs["end_of_clearing_day"] = to_string((int)rhs.end_of_clearing_day_c);
	lhs["state_priority"] = to_string((int)rhs.state_priority_c);
	lhs["fill_and_store"] = to_string((int)rhs.fill_and_store_c);
	lhs["all_or_none"] = to_string((int)rhs.all_or_none_c);
	lhs["imb_orders_allwd"] = to_string((int)rhs.imb_orders_allwd_c);
	lhs["mtl_orders_rlot_allwd"] = to_string((int)rhs.mtl_orders_rlot_allwd_c);
	lhs["allow_hidd_aggr"] = to_string((int)rhs.allow_hidd_aggr_c);
	lhs["best_limit"] = to_string((int)rhs.best_limit_c);
	lhs["market_bid"] = to_string((int)rhs.market_bid_c);
	lhs["price_stabilization"] = to_string((int)rhs.price_stabilization_c);
	lhs["short_sell"] = to_string((int)rhs.short_sell_c);
	lhs["allow_cp_mar"] = to_string((int)rhs.allow_cp_mar_c);
	lhs["allow_cp_lim"] = to_string((int)rhs.allow_cp_lim_c);
	lhs["allow_undisclosed_qty"] = to_string((int)rhs.allow_undisclosed_qty_c);
	lhs["sso_orders_allowed"] = to_string((int)rhs.sso_orders_allowed_c);
	lhs["stop_orders_allowed"] = to_string((int)rhs.stop_orders_allowed_c);
	lhs["good_till_session"] = to_string((int)rhs.good_till_session_c);
	lhs["priority_ranking"] = to_string((int)rhs.priority_ranking_c);
	lhs["fix_state_number"] = to_string((int)rhs.fix_state_number_c);
	
	return lhs;
}


// typedef struct answer_trd_report_item
// typedef struct answer_trd_report_party_item
// typedef struct answer_underlying_adjustment_item
// typedef struct answer_underlying_indices_item
// typedef struct answer_user_type_info_item
// typedef struct answer_valid_sector_code_item
// typedef struct at_the_money_update_item
// typedef struct block_order_response_item
// typedef struct block_order_trans_item
// typedef struct user_code
// typedef struct block_order_trans_p_item
// typedef struct block_price_trans_item
// typedef struct block_price_trans_p_item
// typedef struct da28
// typedef struct account
// typedef struct orig_series
// typedef struct match_id
// typedef struct countersign_code
// typedef struct pos_account
// typedef struct combo_series
// typedef struct combo_trade_report_trans_item
// typedef struct corp_action_update_bu53_item
// typedef struct prio_crossing
// typedef struct whose
// typedef struct equil_price_update_item
// typedef struct exchange_rate_answer_item
// typedef struct ext_mass_quote_trans_item
// typedef struct ext_mass_quote_update_item
// typedef struct instrument_status_info_item
inline std::ostream& operator << (std::ostream &lhs, const instrument_status_info_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", seconds_to_state_change: " << rhs.seconds_to_state_change_n
		<< ", state_number: " << rhs.state_number_n
		<< ", warning_msg: " << to_string(rhs.warning_msg_s)
		<< ", state_level: " << rhs.state_level_e
		<< ", actual_start_date: " << to_string(rhs.actual_start_date_s)
		<< ", actual_start_time: " << to_string(rhs.actual_start_time_s)
		<< ", next_planned_start_date: " << to_string(rhs.next_planned_start_date_s)
		<< ", next_planned_start_time: " << to_string(rhs.next_planned_start_time_s)
	;
}

inline vector_t& operator << (vector_t &lhs, const instrument_status_info_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("seconds_to_state_change");
	lhs.push_back(to_string(rhs.seconds_to_state_change_n));
	lhs.push_back("state_number");
	lhs.push_back(to_string(rhs.state_number_n));
	lhs.push_back("warning_msg");
	lhs.push_back(to_string(rhs.warning_msg_s));
	lhs.push_back("state_level");
	lhs.push_back(to_string(rhs.state_level_e));
	lhs.push_back("actual_start_date");
	lhs.push_back(to_string(rhs.actual_start_date_s));
	lhs.push_back("actual_start_time");
	lhs.push_back(to_string(rhs.actual_start_time_s));
	lhs.push_back("next_planned_start_date");
	lhs.push_back(to_string(rhs.next_planned_start_date_s));
	lhs.push_back("next_planned_start_time");
	lhs.push_back(to_string(rhs.next_planned_start_time_s));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const instrument_status_info_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["seconds_to_state_change"] = to_string(rhs.seconds_to_state_change_n);
	lhs["state_number"] = to_string(rhs.state_number_n);
	lhs["warning_msg"] = to_string(rhs.warning_msg_s);
	lhs["state_level"] = to_string(rhs.state_level_e);
	lhs["actual_start_date"] = to_string(rhs.actual_start_date_s);
	lhs["actual_start_time"] = to_string(rhs.actual_start_time_s);
	lhs["next_planned_start_date"] = to_string(rhs.next_planned_start_date_s);
	lhs["next_planned_start_time"] = to_string(rhs.next_planned_start_time_s);
	
	return lhs;
}


// typedef struct limit_change_item
inline std::ostream& operator << (std::ostream &lhs, const limit_change_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", upper_limit: " << rhs.upper_limit_i
		<< ", lower_limit: " << rhs.lower_limit_i
		<< ", reference_premium: " << rhs.reference_premium_i
		<< ", price_source_rule: " << rhs.price_source_rule_n
	;
}

inline vector_t& operator << (vector_t &lhs, const limit_change_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("upper_limit");
	lhs.push_back(isNoValue(rhs.upper_limit_i) ? EMPTY : to_string(rhs.upper_limit_i));
	lhs.push_back("lower_limit");
	lhs.push_back(isNoValue(rhs.lower_limit_i) ? EMPTY : to_string(rhs.lower_limit_i));
	lhs.push_back("reference_premium");
	lhs.push_back(isNoValue(rhs.reference_premium_i) ? EMPTY : to_string(rhs.reference_premium_i));
	lhs.push_back("price_source_rule");
	lhs.push_back(to_string(rhs.price_source_rule_n));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const limit_change_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["upper_limit"] = isNoValue(rhs.upper_limit_i) ? EMPTY : to_string(rhs.upper_limit_i);
	lhs["lower_limit"] = isNoValue(rhs.lower_limit_i) ? EMPTY : to_string(rhs.lower_limit_i);
	lhs["reference_premium"] = isNoValue(rhs.reference_premium_i) ? EMPTY : to_string(rhs.reference_premium_i);
	lhs["price_source_rule"] = to_string(rhs.price_source_rule_n);
	
	return lhs;
}


// typedef struct mass_quote_trans_item
// typedef struct mass_quote_update_item
// typedef struct message_information_item
// typedef struct da87
// typedef struct multi_leg_order_insert_item
// typedef struct multi_leg_order_insert_p_item
// typedef struct da18
// typedef struct upper_level_series
inline std::ostream& operator << (std::ostream &lhs, const upper_level_series_t &rhs){
	return lhs << series_t{rhs.country_c, rhs.market_c, rhs.instrument_group_c, rhs.modifier_c, rhs.commodity_n, rhs.expiration_date_n, rhs.strike_price_i};
	/*
	return lhs << (int)rhs.country_c
		<< "-" << (int)rhs.market_c
		<< "-" << (int)rhs.instrument_group_c
		<< "-" << (int)rhs.modifier_c
		<< "-" << rhs.commodity_n
		<< "-" << ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
			+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100) 
			+ (rhs.expiration_date_n & 0b0000000000011111))
		<< "-" << rhs.expiration_date_n
		<< "-" << rhs.strike_price_i
	;
	*/
}
/*
inline string_t to_string(const upper_level_series_t &rhs){
    stringstream_t ss;
	
	ss << (int)rhs.country_c
		<< "-" << (int)rhs.market_c
		<< "-" << (int)rhs.instrument_group_c
		<< "-" << (int)rhs.modifier_c
		<< "-" << rhs.commodity_n
		<< "-" << ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
			+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100) 
			+ (rhs.expiration_date_n & 0b0000000000011111))
		<< "-" << rhs.expiration_date_n
		<< "-" << rhs.strike_price_i
		<< "-" << rhs.strike_price_i;
	;
	
	return ss.str();
}
*/
inline vector_t& operator << (vector_t &lhs, const upper_level_series_t &rhs){
	lhs.push_back("upper_level_series.country");
	lhs.push_back(to_string((int)rhs.country_c));
	lhs.push_back("upper_level_series.market");
	lhs.push_back(to_string((int)rhs.market_c));
	lhs.push_back("upper_level_series.instrument_group");
	lhs.push_back(to_string((int)rhs.instrument_group_c));
	lhs.push_back("upper_level_series.modifier");
	lhs.push_back(to_string((int)rhs.modifier_c));
	lhs.push_back("upper_level_series.commodity");
	lhs.push_back(to_string(rhs.commodity_n));
	
	lhs.push_back("upper_level_series.expiration_date");
	int expiration_date_n  = ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
		+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100)
		+ (rhs.expiration_date_n & 0b0000000000011111))
	;
	lhs.push_back(to_string(expiration_date_n));
	
	lhs.push_back("upper_level_series.strike_price");
	lhs.push_back(to_string(rhs.strike_price_i));
	
	return lhs;
}

inline map_t& operator << (map_t&lhs, const upper_level_series_t &rhs){
	lhs["upper_level_series.country"] = to_string((int)rhs.country_c);
	lhs["upper_level_series.market"] = to_string((int)rhs.market_c);
	lhs["upper_level_series.instrument_group"] = to_string((int)rhs.instrument_group_c);
	lhs["upper_level_series.modifier"] = to_string((int)rhs.modifier_c);
	lhs["upper_level_series.commodity"] = to_string(rhs.commodity_n);
	
	int expiration_date_n  = ((0 == rhs.expiration_date_n) ? 0 : ((1989 + (rhs.expiration_date_n >> 9)) * 10000)
		+ (((rhs.expiration_date_n & 0b0000000111100000) >> 5) * 100)
		+ (rhs.expiration_date_n & 0b0000000000011111))
	;
	lhs["upper_level_series.expiration_date"] = to_string(expiration_date_n);
	
	lhs["upper_level_series.strike_price"] = to_string(rhs.strike_price_i);
	
	return lhs;
}


// typedef struct tick_size
inline std::ostream& operator << (std::ostream &lhs, const tick_size_t &rhs){
	return lhs << "step_size: " << rhs.step_size_i
		<< ", lower_limit: " << rhs.lower_limit_i
		<< ", upper_limit: " << rhs.upper_limit_i
	;
}

/*
inline vector_t & operator << (vector_t &lhs, const tick_size_t &rhs){
	lhs.push_back("step_size");
	lhs.push_back(to_string(rhs.step_size_i));
	lhs.push_back("lower_limit");
	lhs.push_back(to_string(rhs.lower_limit_i));
	lhs.push_back("upper_limit");
	lhs.push_back(to_string(rhs.upper_limit_i));
	
	return lhs;
}
*/

// typedef struct order_change_separate
// typedef struct search_series
// typedef struct ref_price_change_item
// typedef struct settle_price_update_item
// typedef struct bid_side
// typedef struct ask_side
// typedef struct da54
// typedef struct add_tm_combo
// typedef struct alter_trans
// typedef struct answer_add_tm_combo
// typedef struct answer_at_the_money
// typedef struct answer_bi73_signals_sent
// typedef struct answer_bi7_signals_sent
inline std::ostream& operator << (std::ostream &lhs, const answer_bi7_signals_sent_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_block_size
// typedef struct answer_broker
// typedef struct answer_business_date
inline std::ostream& operator << (std::ostream &lhs, const answer_business_date_t &rhs){
	return lhs << rhs.transaction_type
		<< ", omex_version: " << to_string(rhs.omex_version_s)
		<< ", business_date: " << to_string(rhs.business_date_s)
		<< ", utc_date: " << to_string(rhs.utc_date_s)
		<< ", utc_time: " << to_string(rhs.utc_time_s)
		<< ", tz_variable: " << to_string(rhs.tz_variable_s)
		<< ", utc_offset: " << rhs.utc_offset_i
	;
}

// typedef struct answer_central_group
// typedef struct answer_clearing_date
inline std::ostream& operator << (std::ostream &lhs, const answer_clearing_date_t &rhs){
	return lhs << rhs.transaction_type
		<< ", partition_low: " << rhs.partition_low
		<< ", partition_high: " << rhs.partition_high
		<< ", omex_version: " << to_string(rhs.omex_version_s)
		<< ", business_date: " << to_string(rhs.business_date_s)
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_converted_series
// typedef struct answer_corp_action_da53
// typedef struct answer_currency
// typedef struct answer_deal_source
inline std::ostream& operator << (std::ostream &lhs, const answer_deal_source_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_exchange_da24
inline std::ostream& operator << (std::ostream &lhs, const answer_exchange_da24_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
	;
}

// typedef struct answer_ext_mass_quote_update
// typedef struct answer_hdr
// typedef struct answer_instrument
inline std::ostream& operator << (std::ostream &lhs, const answer_instrument_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_instrument_group
inline std::ostream& operator << (std::ostream &lhs, const answer_instrument_group_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_instrument_status
// typedef struct answer_limit
inline std::ostream& operator << (std::ostream &lhs, const answer_limit_t &rhs){
	return lhs << rhs.transaction_type
		<< ", series: " << rhs.series
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_market
inline std::ostream& operator << (std::ostream &lhs, const answer_market_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_mass_quote_update
// typedef struct answer_missing_trade_hdr
// typedef struct answer_mm_protection
// typedef struct answer_next_series_hdr
// typedef struct answer_non_trading_days
inline std::ostream& operator << (std::ostream &lhs, const answer_non_trading_days_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_partition
// typedef struct answer_prel_settlement
// typedef struct answer_price_vola_settl
inline std::ostream& operator << (std::ostream &lhs, const answer_price_vola_settl_t &rhs){
	return lhs << rhs.transaction_type
		<< ", items: " << rhs.items_n
		<< ", segment_number: " << rhs.segment_number_n
		<< ", settlement_price_type: " << (int)rhs.settlement_price_type_c
	;
}

// typedef struct answer_ref_price_trans
inline std::ostream& operator << (std::ostream &lhs, const answer_ref_price_trans_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_segment_hdr
inline std::ostream& operator << (std::ostream &lhs, const answer_segment_hdr_t &rhs){
	return lhs << rhs.transaction_type
		<< ", items: " << rhs.items_n
		<< ", size: " << rhs.size_n
		<< ", segment_number: " << rhs.segment_number_n
	;
}

// typedef struct answer_state_type
// typedef struct answer_stop_order
// typedef struct answer_tot_equil_prices
// typedef struct answer_tot_ob
// typedef struct answer_tot_ob_id
// typedef struct answer_tot_order
// typedef struct answer_trade_report_types
// typedef struct answer_trade_statistics
inline std::ostream& operator << (std::ostream &lhs, const answer_trade_statistics_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_trading_state
inline std::ostream& operator << (std::ostream &lhs, const answer_trading_state_t &rhs){
	return lhs << rhs.transaction_type
		<< ", segment_number: " << rhs.segment_number_n
		<< ", items: " << rhs.items_n
	;
}

// typedef struct answer_trd_report
// typedef struct answer_trd_report_party
// typedef struct answer_underlying_adjustment
// typedef struct answer_underlying_indices
// typedef struct answer_user_type_info
// typedef struct answer_valid_sector_code
// typedef struct application_status
inline std::ostream& operator << (std::ostream &lhs, const application_status_t &rhs){
	return lhs << rhs.transaction_type
		<< ", series: " << rhs.series
		<< ", application_status: " << rhs.application_status_i
	;
}

// typedef struct at_the_money_update
// typedef struct basic_order
// typedef struct basic_order_update
// typedef struct basic_trade_ticker
inline std::ostream& operator << (std::ostream &lhs, const basic_trade_ticker_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", timestamp_match: " << rhs.timestamp_match
		<< ", time_of_publication: " << rhs.time_of_publication
		<< ", execution_event_nbr: " << rhs.execution_event_nbr_u
		<< ", match_group_nbr: " << rhs.match_group_nbr_u
		<< ", deal_quantity: " << rhs.deal_quantity_i
		<< ", deal_price: " << rhs.deal_price_i
		<< ", state_number: " << rhs.state_number_n
		<< ", segment_number: " << rhs.segment_number_n
		<< ", aggressive: " << (int)rhs.aggressive
	;
}

inline vector_t& operator << (vector_t &lhs, const basic_trade_ticker_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("timestamp_match.tv_sec");
    lhs.push_back(to_string(rhs.timestamp_match.tv_sec));
    lhs.push_back("timestamp_match.tv_nsec");
	lhs.push_back(to_string(rhs.timestamp_match.tv_nsec));
    lhs.push_back("time_of_publication.tv_sec");
	lhs.push_back(to_string(rhs.time_of_publication.tv_sec));
    lhs.push_back("time_of_publication.tv_nsec");
	lhs.push_back(to_string(rhs.time_of_publication.tv_nsec));
	lhs.push_back("execution_event_nbr");
	lhs.push_back(to_string(rhs.execution_event_nbr_u));
	lhs.push_back("match_group_nbr");
	lhs.push_back(to_string(rhs.match_group_nbr_u));
	lhs.push_back("deal_quantity");
	lhs.push_back(to_string(rhs.deal_quantity_i));
	lhs.push_back("deal_price");
	lhs.push_back(isNoValue(rhs.deal_price_i) ? EMPTY : to_string(rhs.deal_price_i));
	lhs.push_back("state_number");
	lhs.push_back(to_string(rhs.state_number_n));
	lhs.push_back("segment_number");
	lhs.push_back(to_string(rhs.segment_number_n));
	lhs.push_back("aggressive");
	lhs.push_back(to_string((int)rhs.aggressive));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const basic_trade_ticker_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["timestamp_match.tv_sec"] = to_string(rhs.timestamp_match.tv_sec);
    lhs["timestamp_match.tv_nsec"] = to_string(rhs.timestamp_match.tv_nsec);
    lhs["time_of_publication.tv_sec"] = to_string(rhs.time_of_publication.tv_sec);
    lhs["time_of_publication.tv_nsec"] = to_string(rhs.time_of_publication.tv_nsec);
	lhs["execution_event_nbr"] = to_string(rhs.execution_event_nbr_u);
	lhs["match_group_nbr"] = to_string(rhs.match_group_nbr_u);
	lhs["deal_quantity"] = to_string(rhs.deal_quantity_i);
	lhs["deal_price"] = isNoValue(rhs.deal_price_i) ? EMPTY : to_string(rhs.deal_price_i);
	lhs["state_number"] = to_string(rhs.state_number_n);
	lhs["segment_number"] = to_string(rhs.segment_number_n);
	lhs["aggressive"] = to_string((int)rhs.aggressive);
	
	return lhs;
}


// typedef struct bb_change_separate
// typedef struct block_order_response
// typedef struct block_order_trans
// typedef struct block_order_trans_p
// typedef struct block_price_trans
// typedef struct block_price_trans_p
// typedef struct broadcast_hdr
inline std::ostream& operator << (std::ostream &lhs, const broadcast_hdr_t &rhs){
	return lhs << rhs.broadcast_type
		<< ", items: " << rhs.items_n
		<< ", size: " << rhs.size_n
	;
}

// typedef struct broadcast_segment_hdr
inline std::ostream& operator << (std::ostream &lhs, const broadcast_segment_hdr_t &rhs){
	return lhs << rhs.broadcast_type
		<< ", items: " << rhs.items_n
		<< ", size: " << rhs.size_n
		<< ", segment_number: " << rhs.segment_number_n
	;
}

// typedef struct broker_trans
// typedef struct broker_trans_p
// typedef struct central_group_update
// typedef struct centre_point_order
// typedef struct clearing_info
// typedef struct cl_bt_settlement_inst
// typedef struct cl_commission_api
// typedef struct cl_counterparty_tlx
// typedef struct cl_trade_base_api
// typedef struct cl_trade_bt_api
// typedef struct cl_trade_cancel_trade_api
// typedef struct cl_trade_fixed_income_api
// typedef struct cl_trade_ise_api
// typedef struct cl_trade_secur_part
// typedef struct cl_trade_sgx_api
// typedef struct cl_trade_trade_report_api
// typedef struct cl_trade_warrants_api
// typedef struct combo_acc_trans
// typedef struct combo_acc_trans_p
// typedef struct combo_trade_report_trans
// typedef struct combo_trans_part
// typedef struct combo_trans_part_p
// typedef struct commit_block_participant_request
// typedef struct commit_block_ptlg_request
// typedef struct commit_mass_cancel_participant_request
// typedef struct commit_mass_cancel_ptlg_request
// typedef struct corp_action_update_bu53
// typedef struct cppx_confirmation_trans
// typedef struct cppx_confirmation_trans_p
// typedef struct cppx_initiation_trans
// typedef struct cppx_initiation_trans_p
// typedef struct delete_trans
// typedef struct delete_trans_p
// typedef struct destination_item
// typedef struct document_url
// typedef struct equil_price_update
// typedef struct exchange_info
// typedef struct exchange_rate_answer
// typedef struct exchange_rate_query
// typedef struct exchange_rate_update
// typedef struct extended_trade_ticker
inline std::ostream& operator << (std::ostream &lhs, const extended_trade_ticker_t &rhs){
	return lhs << "trade_condition: " << rhs.trade_condition_n
		<< ", deal_info: " << rhs.deal_info_n
	;
}

// typedef struct ext_mass_quote_trans
// typedef struct ext_quote_update
// typedef struct fixed_income_trade_ticker
inline std::ostream& operator << (std::ostream &lhs, const fixed_income_trade_ticker_t &rhs){
	return lhs << "corresponding_yield_price: " << rhs.corresponding_yield_price_i;
}

// typedef struct free_text
// typedef struct half_trade_ticker
inline std::ostream& operator << (std::ostream &lhs, const half_trade_ticker_t &rhs){
	return lhs << "trading_code: " << rhs.trading_code
		<< ", trade_quantity: " << rhs.trade_quantity_i
		<< ", block: " << rhs.block_n
		<< ", bid_or_ask: " << (int)rhs.bid_or_ask_c
		<< ", deal_source: " << (int)rhs.deal_source_c
	;
}

inline vector_t& operator << (vector_t &lhs, const half_trade_ticker_t &rhs){
	lhs.push_back("trading_code");
	lhs.push_back(to_string(rhs.trading_code));
	lhs.push_back("trade_quantity");
	lhs.push_back(to_string(rhs.trade_quantity_i));
	lhs.push_back("block");
	lhs.push_back(to_string(rhs.block_n));
	lhs.push_back("bid_or_ask");
	lhs.push_back(to_string((int)rhs.bid_or_ask_c));
	lhs.push_back("deal_source");
	lhs.push_back(to_string((int)rhs.deal_source_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const half_trade_ticker_t &rhs){
	lhs["trading_code"] = to_string(rhs.trading_code);
	lhs["trade_quantity"] = to_string(rhs.trade_quantity_i);
	lhs["block"] = to_string(rhs.block_n);
	lhs["bid_or_ask"] = to_string((int)rhs.bid_or_ask_c);
	lhs["deal_source"] = to_string((int)rhs.deal_source_c);
	
	return lhs;
}


// typedef struct hv_alter_trans
// typedef struct hv_alter_trans_p
// typedef struct hv_order_trans
// typedef struct hv_order_trans_p
// typedef struct hv_price_2_trans
// typedef struct hv_price_2_trans_p
// typedef struct inactive_order
// typedef struct indicative_quote
// typedef struct info_heartbeat
inline std::ostream& operator << (std::ostream &lhs, const info_heartbeat_t &rhs){
	return lhs << "heartbeat_interval: " << (int)rhs.heartbeat_interval_c
		<< ", instance: " << (int)rhs.instance_c
		<< ", tot_instances: " << (int)rhs.tot_instances_c
		<< ", description: " << to_string(rhs.description_s)
	;
}

// typedef struct info_ready
inline std::ostream& operator << (std::ostream &lhs, const info_ready_t &rhs){
	return lhs << "info_type: " << rhs.info_type_i
		<< ", series: " << rhs.series
		<< ", business_date: " << to_string(rhs.business_date_s)
		<< ", sent_date: " << to_string(rhs.sent_date_s)
		<< ", sent_time: " << to_string(rhs.sent_time_s)
		<< ", clearing_date: " << to_string(rhs.clearing_date_s)
		<< ", seq_num_srm: " << rhs.seq_num_srm_n
	;
}

// typedef struct instrument_status_info
// typedef struct item_hdr
inline std::ostream& operator << (std::ostream &lhs, const item_hdr_t &rhs){
	return lhs << "items: " << rhs.items_n << ", size: " << rhs.size_n;
}

// typedef struct limit_change
inline std::ostream& operator << (std::ostream &lhs, const limit_change_t &rhs){
	return lhs << "broadcast_type: " << rhs.broadcast_type
		<< ", items: " << rhs.items_n
	;
}

// typedef struct linked_order_leg
// typedef struct linked_order_leg_number
// typedef struct long_stop_order_trans
// typedef struct long_stop_order_trans_p
// typedef struct market_info_base
inline std::ostream& operator << (std::ostream &lhs, const market_info_base_t &rhs){
	return lhs << "opening_price: " << rhs.opening_price_i
		<< ", high_price: " << rhs.high_price_i
		<< ", low_price: " << rhs.low_price_i
		<< ", last_price: " << rhs.last_price_i
		<< ", volume: " << rhs.volume_u
		<< ", turnover: " << rhs.turnover_u
		<< ", number_of_deals: " << rhs.number_of_deals_u
		<< ", hhmmss: " << to_string(rhs.hhmmss_s)
		<< ", trend_indicator: " << rhs.trend_indicator_c
		<< ", deal_source: " << (int)rhs.deal_source_c
	;
}

inline vector_t& operator << (vector_t &lhs, const market_info_base_t &rhs){
	lhs.push_back("opening_price");
	lhs.push_back(isNoValue(rhs.opening_price_i) ? EMPTY : to_string(rhs.opening_price_i));
	
	lhs.push_back("high_price");
	lhs.push_back(isNoValue(rhs.high_price_i) ? EMPTY : to_string(rhs.high_price_i));
	
	lhs.push_back("low_price");
	lhs.push_back(isNoValue(rhs.low_price_i) ? EMPTY : to_string(rhs.low_price_i));
	
	lhs.push_back("last_price");
	lhs.push_back(isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i));
	
	lhs.push_back("volume");
	lhs.push_back(to_string(rhs.volume_u));
	
	lhs.push_back("turnover");
	lhs.push_back(to_string(rhs.turnover_u));
	
	lhs.push_back("number_of_deals");
	lhs.push_back(to_string(rhs.number_of_deals_u));
	
	lhs.push_back("hhmmss");
	lhs.push_back(to_string(rhs.hhmmss_s));
	
	lhs.push_back("trend_indicator");
	lhs.push_back(string_t(1, rhs.trend_indicator_c));
	
	lhs.push_back("deal_source");
	lhs.push_back(to_string((int)rhs.deal_source_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const market_info_base_t &rhs){
	lhs["opening_price"] = isNoValue(rhs.opening_price_i) ? EMPTY : to_string(rhs.opening_price_i);
	
	lhs["high_price"] = isNoValue(rhs.high_price_i) ? EMPTY : to_string(rhs.high_price_i);
	
	lhs["low_price"] = isNoValue(rhs.low_price_i) ? EMPTY : to_string(rhs.low_price_i);
	
	lhs["last_price"] = isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i);
	
	lhs["volume"] = to_string(rhs.volume_u);
	
	lhs["turnover"] = to_string(rhs.turnover_u);
	
	lhs["number_of_deals"] = to_string(rhs.number_of_deals_u);
	
	lhs["hhmmss"] = to_string(rhs.hhmmss_s);
	
	lhs["trend_indicator"] = string_t(1, rhs.trend_indicator_c);
	
	lhs["deal_source"] = to_string((int)rhs.deal_source_c);
	
	return lhs;
}


// typedef struct market_info_index
inline std::ostream& operator << (std::ostream &lhs, const market_info_index_t &rhs){
	return lhs << "opening_price: " << rhs.opening_price_i
		<< ", high_price: " << rhs.high_price_i
		<< ", low_price: " << rhs.low_price_i
		<< ", last_price: " << rhs.last_price_i
		<< ", closing_price: " << rhs.closing_price_i
		<< ", change_previous: " << rhs.change_previous_i
		<< ", change_yesterday: " << rhs.change_yesterday_i
		<< ", points_of_movement: " << rhs.points_of_movement_i
		<< ", date_time_of_dist: " << to_string(rhs.date_time_of_dist_s)
		<< ", date_time_of_comp: " << to_string(rhs.date_time_of_comp_s)
	;
}

inline vector_t& operator << (vector_t &lhs, const market_info_index_t &rhs){
	lhs.push_back("opening_price");
	lhs.push_back(isNoValue(rhs.opening_price_i) ? EMPTY : to_string(rhs.opening_price_i));
	lhs.push_back("high_price");
	lhs.push_back(isNoValue(rhs.high_price_i) ? EMPTY : to_string(rhs.high_price_i));
	lhs.push_back("low_price");
	lhs.push_back(isNoValue(rhs.low_price_i) ? EMPTY : to_string(rhs.low_price_i));
	lhs.push_back("last_price");
	lhs.push_back(isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i));
	lhs.push_back("closing_price");
	lhs.push_back(isNoValue(rhs.closing_price_i) ? EMPTY : to_string(rhs.closing_price_i));
	lhs.push_back("change_previous");
	lhs.push_back(isNoValue(rhs.change_previous_i) ? EMPTY : to_string(rhs.change_previous_i));
	lhs.push_back("change_yesterday");
	lhs.push_back(isNoValue(rhs.change_yesterday_i) ? EMPTY : to_string(rhs.change_yesterday_i));
	lhs.push_back("points_of_movement");
	lhs.push_back(isNoValue(rhs.points_of_movement_i) ? EMPTY : to_string(rhs.points_of_movement_i));
	lhs.push_back("date_time_of_dist");
	lhs.push_back(to_string(rhs.date_time_of_dist_s));
	lhs.push_back("date_time_of_comp");
	lhs.push_back(to_string(rhs.date_time_of_comp_s));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const market_info_index_t &rhs){
	lhs["opening_price"] = isNoValue(rhs.opening_price_i) ? EMPTY : to_string(rhs.opening_price_i);
	lhs["high_price"] = isNoValue(rhs.high_price_i) ? EMPTY : to_string(rhs.high_price_i);
	lhs["low_price"] = isNoValue(rhs.low_price_i) ? EMPTY : to_string(rhs.low_price_i);
	lhs["last_price"] = isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i);
	lhs["closing_price"] = isNoValue(rhs.closing_price_i) ? EMPTY : to_string(rhs.closing_price_i);
	lhs["change_previous"] = isNoValue(rhs.change_previous_i) ? EMPTY : to_string(rhs.change_previous_i);
	lhs["change_yesterday"] = isNoValue(rhs.change_yesterday_i) ? EMPTY : to_string(rhs.change_yesterday_i);
	lhs["points_of_movement"] = isNoValue(rhs.points_of_movement_i) ? EMPTY : to_string(rhs.points_of_movement_i);
	lhs["date_time_of_dist"] = to_string(rhs.date_time_of_dist_s);
	lhs["date_time_of_comp"] = to_string(rhs.date_time_of_comp_s);
	
	return lhs;
}


// typedef struct market_info_oseu
inline std::ostream& operator << (std::ostream &lhs, const market_info_oseu_t &rhs){
	return lhs << "ref_price: " << rhs.ref_price_i;
}

// typedef struct market_info_reason
inline std::ostream& operator << (std::ostream &lhs, const market_info_reason_t &rhs){
	return lhs << "edited_price_info_reason: " << (int)rhs.edited_price_info_reason_c;
}

// typedef struct market_info_series
inline std::ostream& operator << (std::ostream &lhs, const market_info_series_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", reserved: " << rhs.reserved_i
		<< ", all_or_none: " << (int)rhs.all_or_none_c
	;
}

inline vector_t& operator << (vector_t &lhs, const market_info_series_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("reserved");
	lhs.push_back(to_string(rhs.reserved_i));
	lhs.push_back("all_or_none");
	lhs.push_back(to_string((int)rhs.all_or_none_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const market_info_series_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["reserved"] = to_string(rhs.reserved_i);
	lhs["all_or_none"] = to_string((int)rhs.all_or_none_c);
	
	return lhs;
}


// typedef struct market_maker_protection_info
// typedef struct mass_quote_trans
// typedef struct message_core_info
// typedef struct message_information
// typedef struct mm_protection_update
// typedef struct mp_trade_price
// typedef struct multi_leg_order_insert
// typedef struct multi_leg_order_insert_p
// typedef struct multi_leg_order_leg_number
// typedef struct multi_order_response
// typedef struct non_trading_days_update_bu18
// typedef struct ns_block_size
inline std::ostream& operator << (std::ostream &lhs, const ns_block_size_t &rhs){
	return lhs << "maximum_size: " << rhs.maximum_size_u
		<< ", minimum_size: " << rhs.minimum_size_n
		<< ", block: " << rhs.block_n
		<< ", lot_type: " << (int)rhs.lot_type_c
	;
}

inline vector_t& operator << (vector_t &lhs, const ns_block_size_t &rhs){
	lhs.push_back("maximum_size");
	lhs.push_back(to_string(rhs.maximum_size_u));
	lhs.push_back("minimum_size");
	lhs.push_back(to_string(rhs.minimum_size_n));
	lhs.push_back("block");
	lhs.push_back(to_string(rhs.block_n));
	lhs.push_back("lot_type");
	lhs.push_back(to_string((int)rhs.lot_type_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_block_size_t &rhs){
	lhs["maximum_size"] = to_string(rhs.maximum_size_u);
	lhs["minimum_size"] = to_string(rhs.minimum_size_n);
	lhs["block"] = to_string(rhs.block_n);
	lhs["lot_type"] = to_string((int)rhs.lot_type_c);
	
	return lhs;
}


// typedef struct ns_calc_rule
inline std::ostream& operator << (std::ostream &lhs, const ns_calc_rule_t &rhs){
	return lhs << "accr_intr_round: " << rhs.accr_intr_round_u
		<< ", clean_pr_round: " << rhs.clean_pr_round_u
		<< ", yield_conv: " << rhs.yield_conv_n
		<< ", ex_coupon: " << rhs.ex_coupon_n
		<< ", accr_intr_ud: " << (int)rhs.accr_intr_ud_c
		<< ", clean_pr_ud: " << (int)rhs.clean_pr_ud_c
		<< ", day_count_conv: " << (int)rhs.day_count_conv_c
		<< ", eom_count_conv: " << (int)rhs.eom_count_conv_c
		<< ", set_start_consid: " << (int)rhs.set_start_consid_c
		<< ", set_end_consid: " << (int)rhs.set_end_consid_c
		<< ", calculation_conv: " << (int)rhs.calculation_conv_c
		<< ", ex_coupon_calc_type: " << (int)rhs.ex_coupon_calc_type_c
	;
}

// typedef struct ns_combo_series_leg
inline std::ostream& operator << (std::ostream &lhs, const ns_combo_series_leg_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", ratio: " << rhs.ratio_n
		<< ", op_if_buy: " << rhs.op_if_buy_c
		<< ", op_if_sell: " << rhs.op_if_sell_c
	;
}

// typedef struct ns_coupon_dates
inline std::ostream& operator << (std::ostream &lhs, const ns_coupon_dates_t &rhs){
	return lhs << "date_coupdiv: " << to_string(rhs.date_coupdiv_s)
		<< ", date_booksclose: " << to_string(rhs.date_booksclose_s)
		<< ", dividend: " << rhs.dividend_i
	;
}

// typedef struct ns_delta_header
inline std::ostream& operator << (std::ostream &lhs, const ns_delta_header_t &rhs){
	return lhs << "download_ref_number: " << rhs.download_ref_number_q
		<< ", full_answer_timestamp: " << rhs.full_answer_timestamp
		<< ", full_answer: " << (int)rhs.full_answer_c
	;
}

// typedef struct ns_fixed_income
inline std::ostream& operator << (std::ostream &lhs, const ns_fixed_income_t &rhs){
	return lhs << "nominal_value: " << rhs.nominal_value_q
		<< ", coupon_interest: " << rhs.coupon_interest_i
		<< ", dec_in_nominal: " << rhs.dec_in_nominal_n
		<< ", coupon_settlement_days: " << rhs.coupon_settlement_days_n
		<< ", coupon_frequency: " << rhs.coupon_frequency_n
		<< ", rate_determ_days: " << rhs.rate_determ_days_n
		<< ", date_release: " << to_string(rhs.date_release_s)
		<< ", date_termination: " << to_string(rhs.date_termination_s)
		<< ", date_dated: " << to_string(rhs.date_dated_s)
		<< ", date_proceed: " << to_string(rhs.date_proceed_s)
		<< ", fixed_income_type: " << (int)rhs.fixed_income_type_c
		<< ", day_calc_rule: " << (int)rhs.day_calc_rule_c
	;
}

// typedef struct ns_inst_class_basic
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_class_basic_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", upper_level_series: " << rhs.upper_level_series
		<< ", price_quot_factor: " << rhs.price_quot_factor_i
		<< ", contract_size: " << rhs.contract_size_i
		<< ", redemption_value: " << rhs.redemption_value_i
		<< ", undisclosed_min_ord_val: " << rhs.undisclosed_min_ord_val_i
		<< ", opt_min_ord_val: " << rhs.opt_min_ord_val_i
		<< ", opt_min_trade_val: " << rhs.opt_min_trade_val_i
		<< ", derivate_level: " << rhs.derivate_level_n
		<< ", dec_in_strike_price: " << rhs.dec_in_strike_price_n
		<< ", dec_in_contr_size: " << rhs.dec_in_contr_size_n
		<< ", rnt_id: " << rhs.rnt_id_n
		<< ", virt_commodity: " << rhs.virt_commodity_n
		<< ", settlement_days: " << rhs.settlement_days_n
		<< ", settl_day_unit: " << (int)rhs.settl_day_unit_c
		<< ", inc_id: " << to_string(rhs.inc_id_s)
		<< ", name: " << to_string(rhs.name_s)
		<< ", trc_id: " << to_string(rhs.trc_id_s)
		<< ", base_cur: " << to_string(rhs.base_cur_s)
		<< ", traded: " << (int)rhs.traded_c
		<< ", price_unit_premium: " << (int)rhs.price_unit_premium_c
		<< ", price_unit_strike: " << (int)rhs.price_unit_strike_c
		<< ", trd_cur_unit: " << (int)rhs.trd_cur_unit_c
		<< ", db_operation: " << (int)rhs.db_operation_c
	;
}

inline vector_t& operator << (vector_t &lhs, const ns_inst_class_basic_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs << rhs.upper_level_series;
	//lhs.push_back("upper_level_series");
	//lhs.push_back(to_string(rhs.upper_level_series));
	lhs.push_back("price_quot_factor");
	lhs.push_back(to_string(rhs.price_quot_factor_i));
	lhs.push_back("contract_size");
	lhs.push_back(to_string(rhs.contract_size_i));
	lhs.push_back("redemption_value");
	lhs.push_back(to_string(rhs.redemption_value_i));
	lhs.push_back("undisclosed_min_ord_val");
	lhs.push_back(to_string(rhs.undisclosed_min_ord_val_i));
	lhs.push_back("opt_min_ord_val");
	lhs.push_back(to_string(rhs.opt_min_ord_val_i));
	lhs.push_back("opt_min_trade_val");
	lhs.push_back(to_string(rhs.opt_min_trade_val_i));
	lhs.push_back("derivate_level");
	lhs.push_back(to_string(rhs.derivate_level_n));
	lhs.push_back("dec_in_strike_price");
	lhs.push_back(to_string(rhs.dec_in_strike_price_n));
	lhs.push_back("dec_in_contr_size");
	lhs.push_back(to_string(rhs.dec_in_contr_size_n));
	lhs.push_back("rnt_id");
	lhs.push_back(to_string(rhs.rnt_id_n));
	lhs.push_back("virt_commodity");
	lhs.push_back(to_string(rhs.virt_commodity_n));
	lhs.push_back("settlement_days");
	lhs.push_back(to_string(rhs.settlement_days_n));
	lhs.push_back("settl_day_unit");
	lhs.push_back(to_string((int)rhs.settl_day_unit_c));
	lhs.push_back("inc_id");
	lhs.push_back(to_string(rhs.inc_id_s));
	lhs.push_back("name");
	lhs.push_back(to_string(rhs.name_s));
	lhs.push_back("trc_id");
	lhs.push_back(to_string(rhs.trc_id_s));
	lhs.push_back("base_cur");
	lhs.push_back(to_string(rhs.base_cur_s));
	lhs.push_back("traded");
	lhs.push_back(to_string((int)rhs.traded_c));
	lhs.push_back("price_unit_premium");
	lhs.push_back(to_string((int)rhs.price_unit_premium_c));
	lhs.push_back("price_unit_strike");
	lhs.push_back(to_string((int)rhs.price_unit_strike_c));
	lhs.push_back("trd_cur_unit");
	lhs.push_back(to_string((int)rhs.trd_cur_unit_c));
	lhs.push_back("db_operation");
	lhs.push_back(to_string((int)rhs.db_operation_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_inst_class_basic_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs << rhs.upper_level_series;
	//lhs.push_back("upper_level_series");
	//lhs.push_back(to_string(rhs.upper_level_series));
	lhs["price_quot_factor"] = to_string(rhs.price_quot_factor_i);
	lhs["contract_size"] = to_string(rhs.contract_size_i);
	lhs["redemption_value"] = to_string(rhs.redemption_value_i);
	lhs["undisclosed_min_ord_val"] = to_string(rhs.undisclosed_min_ord_val_i);
	lhs["opt_min_ord_val"] = to_string(rhs.opt_min_ord_val_i);
	lhs["opt_min_trade_val"] = to_string(rhs.opt_min_trade_val_i);
	lhs["derivate_level"] = to_string(rhs.derivate_level_n);
	lhs["dec_in_strike_price"] = to_string(rhs.dec_in_strike_price_n);
	lhs["dec_in_contr_size"] = to_string(rhs.dec_in_contr_size_n);
	lhs["rnt_id"] = to_string(rhs.rnt_id_n);
	lhs["virt_commodity"] = to_string(rhs.virt_commodity_n);
	lhs["settlement_days"] = to_string(rhs.settlement_days_n);
	lhs["settl_day_unit"] = to_string((int)rhs.settl_day_unit_c);
	lhs["inc_id"] = to_string(rhs.inc_id_s);
	lhs["name"] = to_string(rhs.name_s);
	lhs["trc_id"] = to_string(rhs.trc_id_s);
	lhs["base_cur"] = to_string(rhs.base_cur_s);
	lhs["traded"] = to_string((int)rhs.traded_c);
	lhs["price_unit_premium"] = to_string((int)rhs.price_unit_premium_c);
	lhs["price_unit_strike"] = to_string((int)rhs.price_unit_strike_c);
	lhs["trd_cur_unit"] = to_string((int)rhs.trd_cur_unit_c);
	lhs["db_operation"] = to_string((int)rhs.db_operation_c);
	
	return lhs;
}


// typedef struct ns_inst_class_oat
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_class_oat_t &rhs){
	return lhs << "limit_order_allwd: " << (int)rhs.limit_order_allwd_c
		<< ", market_orders_allowed: " << (int)rhs.market_orders_allowed_c
		<< ", fill_or_kill_allowed: " << (int)rhs.fill_or_kill_allowed_c
		<< ", fill_and_kill_allowed: " << (int)rhs.fill_and_kill_allowed_c
		<< ", fill_and_store: " << (int)rhs.fill_and_store_c
		<< ", all_or_none: " << (int)rhs.all_or_none_c
		<< ", imb_orders_allwd: " << (int)rhs.imb_orders_allwd_c
		<< ", mtl_orders_rlot_allwd: " << (int)rhs.mtl_orders_rlot_allwd_c
		<< ", allow_hidd_aggr: " << (int)rhs.allow_hidd_aggr_c
		<< ", best_limit: " << (int)rhs.best_limit_c
		<< ", market_bid: " << (int)rhs.market_bid_c
		<< ", price_stabilization: " << (int)rhs.price_stabilization_c
		<< ", short_sell: " << (int)rhs.short_sell_c
		<< ", short_sell_validation: " << (int)rhs.short_sell_validation_c
		<< ", allow_cp_mar: " << (int)rhs.allow_cp_mar_c
		<< ", allow_cp_lim: " << (int)rhs.allow_cp_lim_c
		<< ", allow_undisclosed_qty: " << (int)rhs.allow_undisclosed_qty_c
		<< ", sso_orders_allowed: " << (int)rhs.sso_orders_allowed_c
		<< ", stop_orders_allowed: " << (int)rhs.stop_orders_allowed_c
		<< ", good_till_session: " << (int)rhs.good_till_session_c
		<< ", priority_ranking: " << (int)rhs.priority_ranking_c
	;
}

// typedef struct ns_inst_class_secur
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_class_secur_t &rhs){
	return lhs << "exerc_limit: " << rhs.exerc_limit_i
		<< ", dec_in_deliv: " << rhs.dec_in_deliv_n
		<< ", cleared_dec_in_qty: " << rhs.cleared_dec_in_qty_n
		<< ", dec_in_fixing: " << rhs.dec_in_fixing_n
		<< ", exerc_limit_unit: " << (int)rhs.exerc_limit_unit_c
		<< ", settl_cur_id: " << to_string(rhs.settl_cur_id_s)
		<< ", csd_id: " << to_string(rhs.csd_id_s)
		<< ", fixing_req: " << (int)rhs.fixing_req_c
	;
}

// typedef struct ns_inst_series_basic
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_series_basic_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", step_size_multiple: " << rhs.step_size_multiple_n
		<< ", ins_id: " << to_string(rhs.ins_id_s)
		<< ", long_ins_id: " << to_string(rhs.long_ins_id_s)
		<< ", date_last_trading: " << to_string(rhs.date_last_trading_s)
		<< ", time_last_trading: " << to_string(rhs.time_last_trading_s)
		<< ", date_first_trading: " << to_string(rhs.date_first_trading_s)
		<< ", time_first_trading: " << to_string(rhs.time_first_trading_s)
		<< ", series_status: " << (int)rhs.series_status_c
		<< ", suspended: " << (int)rhs.suspended_c
		<< ", traded_in_click: " << (int)rhs.traded_in_click_c
		<< ", db_operation: " << (int)rhs.db_operation_c
		<< ", trade_reporting_only: " << (int)rhs.trade_reporting_only_c
		<< ", traded: " << (int)rhs.traded_c
	;
}

inline vector_t& operator << (vector_t &lhs, const ns_inst_series_basic_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("step_size_multiple");
	lhs.push_back(to_string(rhs.step_size_multiple_n));
	lhs.push_back("ins_id");
	lhs.push_back(to_string(rhs.ins_id_s));
	lhs.push_back("long_ins_id");
	lhs.push_back(to_string(rhs.long_ins_id_s));
	lhs.push_back("date_last_trading");
	lhs.push_back(to_string(rhs.date_last_trading_s));
	lhs.push_back("time_last_trading");
	lhs.push_back(to_string(rhs.time_last_trading_s));
	lhs.push_back("date_first_trading");
	lhs.push_back(to_string(rhs.date_first_trading_s));
	lhs.push_back("time_first_trading");
	lhs.push_back(to_string(rhs.time_first_trading_s));
	lhs.push_back("series_status");
	lhs.push_back(to_string((int)rhs.series_status_c));
	lhs.push_back("suspended");
	lhs.push_back(to_string((int)rhs.suspended_c));
	lhs.push_back("traded_in_click");
	lhs.push_back(to_string((int)rhs.traded_in_click_c));
	lhs.push_back("db_operation");
	lhs.push_back(to_string((int)rhs.db_operation_c));
	lhs.push_back("trade_reporting_only");
	lhs.push_back(to_string((int)rhs.trade_reporting_only_c));
	lhs.push_back("traded");
	lhs.push_back(to_string((int)rhs.traded_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_inst_series_basic_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["step_size_multiple"] = to_string(rhs.step_size_multiple_n);
	lhs["ins_id"] = to_string(rhs.ins_id_s);
	lhs["long_ins_id"] = to_string(rhs.long_ins_id_s);
	lhs["date_last_trading"] = to_string(rhs.date_last_trading_s);
	lhs["time_last_trading"] = to_string(rhs.time_last_trading_s);
	lhs["date_first_trading"] = to_string(rhs.date_first_trading_s);
	lhs["time_first_trading"] = to_string(rhs.time_first_trading_s);
	lhs["series_status"] = to_string((int)rhs.series_status_c);
	lhs["suspended"] = to_string((int)rhs.suspended_c);
	lhs["traded_in_click"] = to_string((int)rhs.traded_in_click_c);
	lhs["db_operation"] = to_string((int)rhs.db_operation_c);
	lhs["trade_reporting_only"] = to_string((int)rhs.trade_reporting_only_c);
	lhs["traded"] = to_string((int)rhs.traded_c);
	
	return lhs;
}


// typedef struct ns_inst_series_basic_single
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_series_basic_single_t &rhs){
	return lhs << "upper_level_series: " << rhs.upper_level_series
		<< ", contract_size: " << rhs.contract_size_i
		<< ", price_quot_factor: " << rhs.price_quot_factor_i
		<< ", state_number: " << rhs.state_number_n
		<< ", ex_coupon: " << rhs.ex_coupon_n
		<< ", isin_code: " << to_string(rhs.isin_code_s)
		<< ", settlement_date: " << to_string(rhs.settlement_date_s)
		<< ", first_settlement_date: " << to_string(rhs.first_settlement_date_s)
		<< ", date_notation: " << to_string(rhs.date_notation_s)
		<< ", deliverable: " << (int)rhs.deliverable_c
		<< ", effective_exp_date: " << to_string(rhs.effective_exp_date_s)
		<< ", ext_info_source: " << (int)rhs.ext_info_source_c
		<< ", participant_defined: " << (int)rhs.participant_defined_c
	;
}

inline vector_t& operator << (vector_t &lhs, const ns_inst_series_basic_single_t &rhs){
	lhs << rhs.upper_level_series;
	//lhs.push_back("upper_level_series");
	//lhs.push_back(to_string(rhs.upper_level_series));
	lhs.push_back("contract_size");
	lhs.push_back(to_string(rhs.contract_size_i));
	lhs.push_back("price_quot_factor");
	lhs.push_back(to_string(rhs.price_quot_factor_i));
	lhs.push_back("state_number");
	lhs.push_back(to_string(rhs.state_number_n));
	lhs.push_back("ex_coupon");
	lhs.push_back(to_string(rhs.ex_coupon_n));
	lhs.push_back("isin_code");
	lhs.push_back(to_string(rhs.isin_code_s));
	lhs.push_back("settlement_date");
	lhs.push_back(to_string(rhs.settlement_date_s));
	lhs.push_back("first_settlement_date");
	lhs.push_back(to_string(rhs.first_settlement_date_s));
	lhs.push_back("date_notation");
	lhs.push_back(to_string(rhs.date_notation_s));
	lhs.push_back("deliverable");
	lhs.push_back(to_string((int)rhs.deliverable_c));
	lhs.push_back("effective_exp_date");
	lhs.push_back(to_string(rhs.effective_exp_date_s));
	lhs.push_back("ext_info_source");
	lhs.push_back(to_string((int)rhs.ext_info_source_c));
	lhs.push_back("participant_defined");
	lhs.push_back(to_string((int)rhs.participant_defined_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_inst_series_basic_single_t &rhs){
	lhs << rhs.upper_level_series;
	//lhs.push_back("upper_level_series");
	//lhs.push_back(to_string(rhs.upper_level_series));
	lhs["contract_size"] = to_string(rhs.contract_size_i);
	lhs["price_quot_factor"] = to_string(rhs.price_quot_factor_i);
	lhs["state_number"] = to_string(rhs.state_number_n);
	lhs["ex_coupon"] = to_string(rhs.ex_coupon_n);
	lhs["isin_code"] = to_string(rhs.isin_code_s);
	lhs["settlement_date"] = to_string(rhs.settlement_date_s);
	lhs["first_settlement_date"] = to_string(rhs.first_settlement_date_s);
	lhs["date_notation"] = to_string(rhs.date_notation_s);
	lhs["deliverable"] = to_string((int)rhs.deliverable_c);
	lhs["effective_exp_date"] = to_string(rhs.effective_exp_date_s);
	lhs["ext_info_source"] = to_string((int)rhs.ext_info_source_c);
	lhs["participant_defined"] = to_string((int)rhs.participant_defined_c);
	
	return lhs;
}


// typedef struct ns_inst_series_bo
// typedef struct ns_inst_series_id
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_series_id_t &rhs){
	return lhs << "orderbook_id: " << rhs.orderbook_id_i;
}

inline vector_t& operator << (vector_t &lhs, const ns_inst_series_id_t &rhs){
	lhs.push_back("orderbook_id");
	lhs.push_back(to_string(rhs.orderbook_id_i));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_inst_series_id_t &rhs){
	lhs["orderbook_id"] = to_string(rhs.orderbook_id_i);
	
	return lhs;
}


// typedef struct ns_inst_series_power
inline std::ostream& operator << (std::ostream &lhs, const ns_inst_series_power_t &rhs){
	return lhs << "date_delivery_start: " << to_string(rhs.date_delivery_start_s)
		<< ", date_delivery_stop: " << to_string(rhs.date_delivery_stop_s)
	;
}

// typedef struct ns_pre_trade_limit
// typedef struct ns_pre_trade_limit_id
// typedef struct ns_pre_trade_limit_not
// typedef struct ns_pre_trade_limit_param
// typedef struct ns_pre_trade_limit_user
// typedef struct ns_price_tick
inline std::ostream& operator << (std::ostream &lhs, const ns_price_tick_t &rhs){
	return lhs << "tick_size: {" << rhs.tick_size << "}"
		<< ", dec_in_premium: " << rhs.dec_in_premium_n
		<< ", is_fractions: " << rhs.is_fractions_c
	;
}

inline vector_t& operator << (vector_t &lhs, const ns_price_tick_t &rhs){
	lhs.push_back("tick_size.step_size");
	lhs.push_back(to_string(rhs.tick_size.step_size_i));
	lhs.push_back("tick_size.lower_limit");
	lhs.push_back(to_string(rhs.tick_size.lower_limit_i));
	lhs.push_back("tick_size.upper_limit");
	lhs.push_back(to_string(rhs.tick_size.upper_limit_i));
	lhs.push_back("dec_in_premium");
	lhs.push_back(to_string(rhs.dec_in_premium_n));
	lhs.push_back("is_fractions");
	lhs.push_back(string_t(1, rhs.is_fractions_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_price_tick_t &rhs){
	lhs["tick_size.step_size"] = to_string(rhs.tick_size.step_size_i);
	lhs["tick_size.lower_limit"] = to_string(rhs.tick_size.lower_limit_i);
	lhs["tick_size.upper_limit"] = to_string(rhs.tick_size.upper_limit_i);
	lhs["dec_in_premium"] = to_string(rhs.dec_in_premium_n);
	lhs["is_fractions"] = string_t(1, rhs.is_fractions_c);
	
	return lhs;
}


// typedef struct ns_remove
inline std::ostream& operator << (std::ostream &lhs, const ns_remove_t &rhs){
	return lhs << "series: " << rhs.series;
}

// typedef struct ns_underlying_basic
inline std::ostream& operator << (std::ostream &lhs, const ns_underlying_basic_t &rhs){
	return lhs << "commodity: " << rhs.commodity_n
		<< ", linked_commodity: " << rhs.linked_commodity_n
		<< ", state_number: " << rhs.state_number_n
		<< ", dec_in_price: " << rhs.dec_in_price_n
		<< ", com_id: " << to_string(rhs.com_id_s)
		<< ", isin_code: " << to_string(rhs.isin_code_s)
		<< ", name: " << to_string(rhs.name_s)
		<< ", base_cur: " << to_string(rhs.base_cur_s)
		<< ", deliverable: " << (int)rhs.deliverable_c
		<< ", underlying_type: " << (int)rhs.underlying_type_c
		<< ", price_unit: " << (int)rhs.price_unit_c
		<< ", underlying_status: " << (int)rhs.underlying_status_c
		<< ", underlying_issuer: " << to_string(rhs.underlying_issuer_s)
		<< ", sector_code: " << to_string(rhs.sector_code_s)
		<< ", virtual: " << (int)rhs.virtual_c
		<< ", country_id: " << to_string(rhs.country_id_s)
		<< ", ext_provider: " << string_t(1, rhs.ext_provider_c)
		<< ", external_id: " << to_string(rhs.external_id_s)
		<< ", cur_unit: " << (int)rhs.cur_unit_c
		<< ", db_operation: " << (int)rhs.db_operation_c
	;
}

inline vector_t& operator << (vector_t &lhs, const ns_underlying_basic_t &rhs){
	lhs.push_back("commodity");
	lhs.push_back(to_string(rhs.commodity_n));
	lhs.push_back("linked_commodity");
	lhs.push_back(to_string(rhs.linked_commodity_n));
	lhs.push_back("state_number");
	lhs.push_back(to_string(rhs.state_number_n));
	lhs.push_back("dec_in_price");
	lhs.push_back(to_string(rhs.dec_in_price_n));
	lhs.push_back("com_id");
	lhs.push_back(to_string(rhs.com_id_s));
	lhs.push_back("isin_code");
	lhs.push_back(to_string(rhs.isin_code_s));
	lhs.push_back("name");
	lhs.push_back(to_string(rhs.name_s));
	lhs.push_back("base_cur");
	lhs.push_back(to_string(rhs.base_cur_s));
	lhs.push_back("deliverable");
	lhs.push_back(to_string((int)rhs.deliverable_c));
	lhs.push_back("underlying_type");
	lhs.push_back(to_string((int)rhs.underlying_type_c));
	lhs.push_back("price_unit");
	lhs.push_back(to_string((int)rhs.price_unit_c));
	lhs.push_back("underlying_status");
	lhs.push_back(to_string((int)rhs.underlying_status_c));
	lhs.push_back("underlying_issuer");
	lhs.push_back(to_string(rhs.underlying_issuer_s));
	lhs.push_back("sector_code");
	lhs.push_back(to_string(rhs.sector_code_s));
	lhs.push_back("virtual");
	lhs.push_back(to_string((int)rhs.virtual_c));
	lhs.push_back("country_id");
	lhs.push_back(to_string(rhs.country_id_s));
	lhs.push_back("ext_provider");
	lhs.push_back(string_t(1, rhs.ext_provider_c));
	lhs.push_back("external_id");
	lhs.push_back(to_string(rhs.external_id_s));
	lhs.push_back("cur_unit");
	lhs.push_back(to_string((int)rhs.cur_unit_c));
	lhs.push_back("db_operation");
	lhs.push_back(to_string((int)rhs.db_operation_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const ns_underlying_basic_t &rhs){
	lhs["commodity"] = to_string(rhs.commodity_n);
	lhs["linked_commodity"] = to_string(rhs.linked_commodity_n);
	lhs["state_number"] = to_string(rhs.state_number_n);
	lhs["dec_in_price"] = to_string(rhs.dec_in_price_n);
	lhs["com_id"] = to_string(rhs.com_id_s);
	lhs["isin_code"] = to_string(rhs.isin_code_s);
	lhs["name"] = to_string(rhs.name_s);
	lhs["base_cur"] = to_string(rhs.base_cur_s);
	lhs["deliverable"] = to_string((int)rhs.deliverable_c);
	lhs["underlying_type"] = to_string((int)rhs.underlying_type_c);
	lhs["price_unit"] = to_string((int)rhs.price_unit_c);
	lhs["underlying_status"] = to_string((int)rhs.underlying_status_c);
	lhs["underlying_issuer"] = to_string(rhs.underlying_issuer_s);
	lhs["sector_code"] = to_string(rhs.sector_code_s);
	lhs["virtual"] = to_string((int)rhs.virtual_c);
	lhs["country_id"] = to_string(rhs.country_id_s);
	lhs["ext_provider"] = string_t(1, rhs.ext_provider_c);
	lhs["external_id"] = to_string(rhs.external_id_s);
	lhs["cur_unit"] = to_string((int)rhs.cur_unit_c);
	lhs["db_operation"] = to_string((int)rhs.db_operation_c);
	
	return lhs;
}


// typedef struct ob_levels_closing
inline std::ostream& operator << (std::ostream &lhs, const ob_levels_closing_t &rhs){
	return lhs << "closing_price: " << rhs.closing_price_i
		<< ", open_balance: " << rhs.open_balance_u
	;
}

// typedef struct ob_levels_id
// typedef struct ob_levels_next_query
inline std::ostream& operator << (std::ostream &lhs, const ob_levels_next_query_t &rhs){
	return lhs << "segment_number: " << rhs.segment_number_n
		<< ", instance: " << (int)rhs.instance_c
		<< ", instance_next: " << (int)rhs.instance_next_c
		<< ", series_next: " << rhs.series_next
	;
}

// typedef struct ob_levels_query_data
// typedef struct order_change_combined
// typedef struct order_chg_sep_trans_ack
// typedef struct order_info
// typedef struct order_leg_trade_info
// typedef struct order_owner
// typedef struct order_price_change
// typedef struct order_return_info
// typedef struct order_state
// typedef struct order_status
// typedef struct order_submitter
// typedef struct order_trade_info
// typedef struct order_trade_info_asx
// typedef struct order_trans
// typedef struct ose_exchange_info
// typedef struct peg_order
// typedef struct price_2_trans
// typedef struct price_depth
inline std::ostream& operator << (std::ostream &lhs, const price_depth_t &rhs){
	return lhs << "price: " << rhs.price_i
		<< ", price_depth_position: " << (int)rhs.price_depth_position_c
		<< ", price_depth_operator: " << (int)rhs.price_depth_operator_c
		<< ", bid_or_ask: " << (int)rhs.bid_or_ask_c
	;
}

// typedef struct price_depth_delete_levels
inline std::ostream& operator << (std::ostream &lhs, const price_depth_delete_levels_t &rhs){
	return lhs << "price_depth_position: " << (int)rhs.price_depth_position_c
		<< ", levels_to_delete: " << (int)rhs.levels_to_delete_c
		<< ", bid_or_ask: " << (int)rhs.bid_or_ask_c
	;
}

// typedef struct price_depth_series
inline std::ostream& operator << (std::ostream &lhs, const price_depth_series_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", synchronization_number: " << rhs.synchronization_number_u
		<< ", block: " << rhs.block_n
		<< ", premium_levels: " << (int)rhs.premium_levels_c
		<< ", demands_populated: " << (int)rhs.demands_populated_c
		<< ", reserved1: " << rhs.reserved1_u
	;
}

inline vector_t& operator << (vector_t &lhs, const price_depth_series_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("synchronization_number");
	lhs.push_back(to_string(rhs.synchronization_number_u));
	lhs.push_back("block");
	lhs.push_back(to_string(rhs.block_n));
	lhs.push_back("premium_levels");
	lhs.push_back(to_string((int)rhs.premium_levels_c));
	lhs.push_back("demands_populated");
	lhs.push_back(to_string((int)rhs.demands_populated_c));
	lhs.push_back("reserved1");
	lhs.push_back(to_string(rhs.reserved1_u));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const price_depth_series_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["synchronization_number"] = to_string(rhs.synchronization_number_u);
	lhs["block"] = to_string(rhs.block_n);
	lhs["premium_levels"] = to_string((int)rhs.premium_levels_c);
	lhs["demands_populated"] = to_string((int)rhs.demands_populated_c);
	lhs["reserved1"] = to_string(rhs.reserved1_u);
	
	return lhs;
}


// typedef struct price_depth_with_volume
inline std::ostream& operator << (std::ostream &lhs, const price_depth_with_volume_t &rhs){
	return lhs << "price: " << rhs.price_i
		<< ", quantity: " << rhs.quantity_u
		<< ", hidden_quantity: " << (int)rhs.hidden_quantity_c
		<< ", price_depth_position: " << (int)rhs.price_depth_position_c
		<< ", price_depth_operator: " << (int)rhs.price_depth_operator_c
		<< ", bid_or_ask: " << (int)rhs.bid_or_ask_c
	;
}

inline vector_t& operator << (vector_t &lhs, const pdwv_t &rhs){
	int i = 0;
	
	for(auto it = rhs.begin(); rhs.end() != it; it++){
		lhs.push_back(to_string(i) + ".price");
		lhs.push_back(to_string(it->price_i));
		lhs.push_back(to_string(i) + ".quantity");
		lhs.push_back(to_string(it->quantity_u));
		
		i++;
	}
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const pdwv_t &rhs){
	int i = 0;
	
	for(auto it = rhs.begin(); rhs.end() != it; it++){
		lhs[(to_string(i) + ".price")] = to_string(it->price_i);
		lhs[(to_string(i) + ".quantity")] = to_string(it->quantity_u);
		
		i++;
	}
	
	return lhs;
}


// typedef struct price_depth_with_volume_orders
inline std::ostream& operator << (std::ostream &lhs, const price_depth_with_volume_orders_t &rhs){
	return lhs << "price: " << rhs.price_i
		<< ", quantity: " << rhs.quantity_u
		<< ", no_of_orders: " << rhs.no_of_orders_u
		<< ", hidden_quantity: " << (int)rhs.hidden_quantity_c
		<< ", price_depth_position: " << (int)rhs.price_depth_position_c
		<< ", price_depth_operator: " << (int)rhs.price_depth_operator_c
		<< ", bid_or_ask: " << (int)rhs.bid_or_ask_c
	;
}

// typedef struct price_item
// typedef struct price_trans
// typedef struct price_trans_p
// typedef struct price_vola_settl_item
inline std::ostream& operator << (std::ostream &lhs, const price_vola_settl_item_t &rhs){
	return lhs << "series: " << rhs.series
		<< ", last_price: " << rhs.last_price_i
		<< ", settle_price: " << rhs.settle_price_i
		<< ", actual_vol: " << rhs.actual_vol_i
		<< ", theo_price: " << rhs.theo_price_i
		<< ", current_vwv: " << rhs.current_vwv_i
		<< ", calc_vwv: " << rhs.calc_vwv_i
		<< ", prev_vwv: " << rhs.prev_vwv_i
		<< ", risk_free_rate: " << rhs.risk_free_rate_i
		<< ", ulg_price: " << rhs.ulg_price_i
		<< ", implied_vol: " << rhs.implied_vol_i
		<< ", settlement_price_type: " << (int)rhs.settlement_price_type_c
	;
}

inline vector_t& operator << (vector_t &lhs, const price_vola_settl_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs.push_back("last_price");
	lhs.push_back(isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i));
	lhs.push_back("settle_price");
	lhs.push_back(isNoValue(rhs.settle_price_i) ? EMPTY : to_string(rhs.settle_price_i));
	lhs.push_back("actual_vol");
	lhs.push_back(isNoValue(rhs.actual_vol_i) ? EMPTY : to_string(rhs.actual_vol_i));
	lhs.push_back("theo_price");
	lhs.push_back(isNoValue(rhs.theo_price_i) ? EMPTY : to_string(rhs.theo_price_i));
	lhs.push_back("current_vwv");
	lhs.push_back(isNoValue(rhs.current_vwv_i) ? EMPTY : to_string(rhs.current_vwv_i));
	lhs.push_back("calc_vwv");
	lhs.push_back(isNoValue(rhs.calc_vwv_i) ? EMPTY : to_string(rhs.calc_vwv_i));
	lhs.push_back("prev_vwv");
	lhs.push_back(isNoValue(rhs.prev_vwv_i) ? EMPTY : to_string(rhs.prev_vwv_i));
	lhs.push_back("risk_free_rate");
	lhs.push_back(isNoValue(rhs.risk_free_rate_i) ? EMPTY : to_string(rhs.risk_free_rate_i));
	lhs.push_back("ulg_price");
	lhs.push_back(isNoValue(rhs.ulg_price_i) ? EMPTY : to_string(rhs.ulg_price_i));
	lhs.push_back("implied_vol");
	lhs.push_back(isNoValue(rhs.implied_vol_i) ? EMPTY : to_string(rhs.implied_vol_i));
	lhs.push_back("settlement_price_type");
	lhs.push_back(to_string((int)rhs.settlement_price_type_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const price_vola_settl_item_t &rhs){
	lhs << rhs.series;
	//lhs.push_back(SERIES);
	//lhs.push_back(to_string(rhs.series));
	lhs["last_price"] = isNoValue(rhs.last_price_i) ? EMPTY : to_string(rhs.last_price_i);
	lhs["settle_price"] = isNoValue(rhs.settle_price_i) ? EMPTY : to_string(rhs.settle_price_i);
	lhs["actual_vol"] = isNoValue(rhs.actual_vol_i) ? EMPTY : to_string(rhs.actual_vol_i);
	lhs["theo_price"] = isNoValue(rhs.theo_price_i) ? EMPTY : to_string(rhs.theo_price_i);
	lhs["current_vwv"] = isNoValue(rhs.current_vwv_i) ? EMPTY : to_string(rhs.current_vwv_i);
	lhs["calc_vwv"] = isNoValue(rhs.calc_vwv_i) ? EMPTY : to_string(rhs.calc_vwv_i);
	lhs["prev_vwv"] = isNoValue(rhs.prev_vwv_i) ? EMPTY : to_string(rhs.prev_vwv_i);
	lhs["risk_free_rate"] = isNoValue(rhs.risk_free_rate_i) ? EMPTY : to_string(rhs.risk_free_rate_i);
	lhs["ulg_price"] = isNoValue(rhs.ulg_price_i) ? EMPTY : to_string(rhs.ulg_price_i);
	lhs["implied_vol"] = isNoValue(rhs.implied_vol_i) ? EMPTY : to_string(rhs.implied_vol_i);
	lhs["settlement_price_type"] = to_string((int)rhs.settlement_price_type_c);
	
	return lhs;
}


// typedef struct prio_crossing_trans
// typedef struct prio_crossing_trans_p
// typedef struct quantity_condition
// typedef struct query_amended_trades
// typedef struct query_at_the_money
// typedef struct query_bi73_signals_sent
// typedef struct query_bi7_signals_sent
// typedef struct query_bi81_broadcasts_sent
// typedef struct query_block_size
// typedef struct query_broker
// typedef struct query_business_date

// typedef struct query_central_group
// typedef struct query_clearing_date
// typedef struct query_combo
// typedef struct query_converted_series
// typedef struct query_corp_action
// typedef struct query_currency
// typedef struct query_deal_source
// typedef struct query_delta
// typedef struct query_exchange_dq24
// typedef struct query_ext_mass_quote_update
// typedef struct query_hdr
// typedef struct query_instrument
// typedef struct query_instrument_group
// typedef struct query_instrument_status
// typedef struct query_limit_trans
// typedef struct query_market
// typedef struct query_mass_quote_update
// typedef struct query_missing_trade
// typedef struct query_mm_protection
// typedef struct query_non_trading_days
// typedef struct query_order_history_server
// typedef struct query_order_history_server_next
// typedef struct query_order_history_server_p
// typedef struct query_partition
// typedef struct query_prel_settlement
// typedef struct query_pre_trade_limit
// typedef struct query_price_vola_settl
// typedef struct query_ref_price_trans
// typedef struct query_state_type
// typedef struct query_tot_equil_prices
// typedef struct query_tot_ob
// typedef struct query_tot_order
// typedef struct query_tot_order_p
// typedef struct query_tot_party
// typedef struct query_trade_report_types
// typedef struct query_trade_statistics
// typedef struct query_trade_ticker
// typedef struct query_trading_state
// typedef struct query_underlying_adjustment
// typedef struct query_user_type_info
// typedef struct query_valid_sector_code
// typedef struct quote_request_vol
// typedef struct quote_request_vol_info
// typedef struct ranking_time
// typedef struct ref_price_change
// typedef struct reserve_order
// typedef struct segment_instance_number
// typedef struct settle_price_update
// typedef struct set_mm_protection
// typedef struct single_order_insert
// typedef struct single_order_update
// typedef struct stop_order_trans
// typedef struct stop_order_trans_p
// typedef struct sub_item_hdr
// typedef struct suspend_resume_trading
// typedef struct time_in_force
// typedef struct tm_trade_rpt_trans
// typedef struct trade_report_1_trans
// typedef struct trade_report_1_trans_p
// typedef struct trade_report_2_trans
// typedef struct trade_report_trade_ticker
inline std::ostream& operator << (std::ostream &lhs, const trade_report_trade_ticker_t &rhs){
	return lhs << "trade_report_type: " << (int)rhs.trade_report_type
		<< ", settlement_date: " << to_string(rhs.settlement_date_s)
		<< ", time_of_agreement_date: " << to_string(rhs.time_of_agreement_date_s)
		<< ", time_of_agreement_time: " << to_string(rhs.time_of_agreement_time_s)
		<< ", outside_info_spread_: " << (int)rhs.outside_info_spread_c
	;
}

inline vector_t& operator << (vector_t &lhs, const trade_report_trade_ticker_t &rhs){
	lhs.push_back("trade_report_type");
	lhs.push_back(to_string((int)rhs.trade_report_type));
	lhs.push_back("settlement_date");
	lhs.push_back(to_string(rhs.settlement_date_s));
	lhs.push_back("time_of_agreement_date");
	lhs.push_back(to_string(rhs.time_of_agreement_date_s));
	lhs.push_back("time_of_agreement_time");
	lhs.push_back(to_string(rhs.time_of_agreement_time_s));
	lhs.push_back("outside_info_spread");
	lhs.push_back(to_string((int)rhs.outside_info_spread_c));
	
	return lhs;
}

inline map_t& operator << (map_t &lhs, const trade_report_trade_ticker_t &rhs){
	lhs["trade_report_type"] = to_string((int)rhs.trade_report_type);
	lhs["settlement_date"] = to_string(rhs.settlement_date_s);
	lhs["time_of_agreement_date"] = to_string(rhs.time_of_agreement_date_s);
	lhs["time_of_agreement_time"] = to_string(rhs.time_of_agreement_time_s);
	lhs["outside_info_spread"] = to_string((int)rhs.outside_info_spread_c);
	
	return lhs;
}


// typedef struct trade_report_trans
// typedef struct trade_ticker_amend
// typedef struct trans_segment_hdr
// typedef struct trigger_on_session_order
// typedef struct trigger_order
// typedef struct undo_info_ready
// typedef struct valid_sector_code_update_bu54

#endif	// __JGATE_HPP__
