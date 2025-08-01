/*
 *
 */
#include "JGATE.hpp"

#include <string>
#include <cstring>
#include <ostream>
#include <iomanip>
#include <bitset>
#include <cmath>

//#include <tbb/scalable_allocator.h>
//#include <tbb/concurrent_queue.h>
#include <tbb/concurrent_unordered_map.h>

#include <boost/functional/hash.hpp>

#include <log4cxx/logger.h>

static log4cxx::LoggerPtr loggerPtr = log4cxx::Logger::getLogger(__FILE__);

int JGATE::cache(pdwv_t &v, const price_depth_with_volume_t &pdwv){
	unsigned int position = pdwv.price_depth_position_c - 1;
	
	//LOG4CXX_DEBUG(loggerPtr, "size: " << v.size() << ", position: " << position << ", operator: " << (int)pdwv.price_depth_operator_c);
	
	if(isAdd(pdwv)){
		try{
			v.insert(v.begin() + position, pdwv);
			return 0;
		}catch(std::exception &e){
			LOG4CXX_ERROR(loggerPtr, e.what());
		}
	}else if(isMod(pdwv)){
		try{
			v.at(position) = pdwv;
			return 0;
		}catch(std::exception &e){
			LOG4CXX_ERROR(loggerPtr, e.what());
		}
	}
	
	return -1;
}

int JGATE::cache(const price_depth_series_t &pds, const price_depth_with_volume_t &pdwv){
	int rc = 0;
	
	if(isBid(pdwv)){
		auto it = bidCache.find(pds);
		
		if(it == std::end(bidCache)){
			auto i = bidCache.insert(std::make_pair(pds, pdwv_t{}));
			LOG4CXX_DEBUG(loggerPtr, "INSERT(bid)[" << pds.series << "]");
			it = i.first;
		}
		
		if(pds.synchronization_number_u <= it->first.synchronization_number_u){
			LOG4CXX_DEBUG(loggerPtr, "synchronization: " << pds.synchronization_number_u << " < " << it->first.synchronization_number_u << " - " << pds.series << " : " << it->first.series);
			return 0;
		}
		
		rc = cache(it->second, pdwv);
		const_cast<price_depth_series_t &>(it->first).synchronization_number_u = pds.synchronization_number_u;
		if(0 == rc){ return BID; }
	}else if(isAsk(pdwv)){
		auto it = askCache.find(pds);
		
		if(it == std::end(askCache)){
			auto i = askCache.insert(std::make_pair(pds, pdwv_t{}));
			LOG4CXX_DEBUG(loggerPtr, "INSERT(ask)[" << pds.series << "]");
			it = i.first;
		}
		
		if(pds.synchronization_number_u <= it->first.synchronization_number_u){
			LOG4CXX_DEBUG(loggerPtr, "synchronization: " << pds.synchronization_number_u << " < " << it->first.synchronization_number_u << " - " << pds.series << " : " << it->first.series);
			return 0;
		}
		
		rc = cache(it->second, pdwv);
		const_cast<price_depth_series_t &>(it->first).synchronization_number_u = pds.synchronization_number_u;
		if(0 == rc){ return ASK; }
	}
	
	return -1;
}

int JGATE::cache(pdwv_t &v, const price_depth_delete_levels_t &pddl){
	int rc = 0;
	
	unsigned int position = pddl.price_depth_position_c - 1;
	int level = pddl.levels_to_delete_c;
	if(v.size() < position + level){
		LOG4CXX_WARN(loggerPtr, "size: " << v.size() << ", position: " << position << ", level: " << level);
		v.resize(position + level);
		rc = -1;
	}
	
	for(int i = 0; i < level; i++){
		try{
			v.erase(v.begin() + position);
		}catch(std::exception &e){
			LOG4CXX_ERROR(loggerPtr, e.what());
			rc = -1;
		}
	}
	
	return rc;
}

int JGATE::cache(const price_depth_series_t &pds, const price_depth_delete_levels_t &pddl){
	int rc;
	
	if(isBid(pddl)){
		auto it = bidCache.find(pds);
		
		if(it == std::end(bidCache)){ return 0; }
		
		if(pds.synchronization_number_u <= it->first.synchronization_number_u){
			LOG4CXX_DEBUG(loggerPtr, "synchronization: " << pds.synchronization_number_u << " < " << it->first.synchronization_number_u);
			return 0;
		}
		rc = cache(it->second, pddl);
		const_cast<price_depth_series_t &>(it->first).synchronization_number_u = pds.synchronization_number_u;
		if(0 == rc){ return BID; }
	}else if(isAsk(pddl)){
		auto it = askCache.find(pds);
		
		if(it == std::end(askCache)){ return 0; }
		
		if(pds.synchronization_number_u <= it->first.synchronization_number_u){
			LOG4CXX_DEBUG(loggerPtr, "synchronization: " << pds.synchronization_number_u << " < " << it->first.synchronization_number_u);
			return 0;
		}
		rc = cache(it->second, pddl);
		const_cast<price_depth_series_t &>(it->first).synchronization_number_u = pds.synchronization_number_u;
		if(0 == rc){ return ASK; }
	}
	
	return -1;
}

/*
 * 共通クエリ
 *
 */


/* CQ68((取引日取得) リクエスト
 * Clearing Date QUERY
 * ref: J-GATE接続仕様解説書 7.3.1
 */
int JGATE::cq68(buffer_t &buffer, const series_t &series){
	int32_t cstatus, txstat;
	uint32_t tid, oid;
	
	buffer_t query = omniMessage(query_clearing_date_t{{'C', 'Q', 68}	// TRANSACTION_TYPE
			, series	// SERIES
			, {0, 0, 0, 0, 0, 0, 0}// SEARCH_SERIES
		}
	);
	
	uint32_t buflen = buffer.capacity();
	cstatus = omniapi_query_ex(omniapiSessionHandle
		, &txstat
		, 5 + ep0
		, (omni_message *)query.data()
		, 1
		, buffer.data()
		, &buflen
		, &tid
		, &oid
	);
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "Clearing Date QUERY failed. - " << omniapiMessage(cstatus));
		return cstatus;
	}
	
	const answer_clearing_date_t *pAnswer = (answer_clearing_date_t *)buffer.data();
	LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
	
	const string_t stream = to_string(pAnswer->transaction_type);
	for(int i = 0; i < pAnswer->items_n; i++){
		const answer_clearing_date_item_t &item = pAnswer->item[i];
		LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
		
		/*
		vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
		v << item;
		natsPub.add(v);
		*/
		std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
		pair->first = to_string(pAnswer->transaction_type);
		pair->second << item;
		natsPub.push(pair);
	}
	
	return 0;
}


/* DQ3(インストルメント・タイプ) リクエスト
 * External query instrument
 */
int JGATE::dq3(buffer_t &buffer, const series_t &series){
	int rc = 0;
	buffer_t query(MAX_REQUEST_SIZE);
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		buffer_t query = omniMessage(query_instrument_t{{'D', 'Q', 3}
				, series
				, segmentNumber
				, {}
			}
		);
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Instrument Type QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_instrument_t *pAnswer = (answer_instrument_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_instrument_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}

/* DQ7
 * External query market
 * マーケット
 */
int JGATE::dq7(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		buffer_t query = omniMessage(query_market_t{{'D', 'Q', 7}
				, series
				, segmentNumber
				, {}
			}
		);
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS !=  cstatus){
			LOG4CXX_ERROR(loggerPtr, "Market QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_market_t *pAnswer = (answer_market_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_market_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
			
			da7Cache[item.market_c] = item;
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}

/* DQ8
 * External query inst. group
 * グループ
 */
int JGATE::dq8(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t oid, tid;
		
		buffer_t query = omniMessage(query_instrument_group_t{{'D', 'Q', 8}
				, series
				, segmentNumber
				, {}
		});
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Instrument Group QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_instrument_group_t *pAnswer = (answer_instrument_group_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_instrument_group_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}

/* DQ24
 * External query exchange
 * 取引所
 */

int32_t JGATE::dq24(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_exchange_dq24_t{{'D', 'Q', 24}
				, series
				, segmentNumber
				, {}
		});
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Exchange QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_exchange_da24_t *pAnswer = (answer_exchange_da24_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_exchange_da24_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item.da24));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item.da24;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item.da24;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}

/* DQ29
 * Query Trading State
 * セッション情報_TSS
 */
int32_t JGATE::dq29(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_trading_state_t{{'D', 'Q', 29}
				, series
				, segmentNumber
				, {}
			}
		);
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Trading State QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_trading_state_t *pAnswer = (answer_trading_state_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_trading_state_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}

/* DQ46
 * Query Deal Source
 * 約定区分
 */
int32_t JGATE::dq46(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_deal_source{{'D', 'Q', 46}
				, series
				, segmentNumber
				, {}
		});
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "DQ46 Deal Source QUERY failed. -" << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_deal_source_t *pAnswer = (answer_deal_source *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_deal_source_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}


/* DQ120(原資産) リクエスト
 * Query Delta Underlying
 */
int32_t JGATE::dq120(buffer_t &buffer, const series_t &series){
	static int64_t downloadRefNumber = -1;
	static time_spec_t fullAnswerTimestamp = {0, 0};
	
	int64_t nextDownloadRefNumber;
	time_spec_t nextFullAnswerTimestamp;
	
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_delta_t{{'D', 'Q', 120}
				, series
				, segmentNumber
				, {}
				, downloadRefNumber
				, fullAnswerTimestamp
			}
		);
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Delta Underlying QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		char *pos = buffer.data();
		const answer_segment_hdr_t *pAnswer = (answer_segment_hdr_t *)pos;
		pos += sizeof(answer_segment_hdr_t);
		
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		for(int i = 0; i < pAnswer->items_n; i++){
			const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
			pos += sizeof(item_hdr_t);
			
			for(int j = 0; j < pItemHdr->items_n; j++){
				const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
				pos += sizeof(sub_item_hdr_t);
				
				const string_t stream = to_string(pAnswer->transaction_type, pSubItemHdr->named_struct_n);
				switch(pSubItemHdr->named_struct_n){
					case 37001: {
						const ns_delta_header_t *pDeltaHeader = (ns_delta_header_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pDeltaHeader));
						nextDownloadRefNumber = pDeltaHeader->download_ref_number_q + 1;
						nextFullAnswerTimestamp = pDeltaHeader->full_answer_timestamp;
					} break;
					case 37002: {	// nop
						const ns_remove_t *pRemove = (ns_remove_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pRemove) << " - nop");
					} break;
					case 37201: {
						const ns_underlying_basic_t *pUnderlyingBasic = (ns_underlying_basic_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pUnderlyingBasic));
						
						/*
						vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
						v << *pUnderlyingBasic;
						natsPub.add(v);
						*/
						std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
						pair->first = to_string(pAnswer->transaction_type);
						pair->second << *pUnderlyingBasic;
						natsPub.push(pair);
					} break;
					case 37202: {	// nop, not use
						const ns_fixed_income_t *pFixedIncome = (ns_fixed_income_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pFixedIncome) << " - nop, not use");
					} break;
					case 37203: {	// nop, not use
						const ns_coupon_dates_t *pCouponDates = (ns_coupon_dates_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pCouponDates) << " - nop, not use");
					} break;
					default: {
						LOG4CXX_WARN(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n) << " nop, unknown");
					} break;
				}
				pos = end(pSubItemHdr);
			}
			pos = end(pItemHdr);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	downloadRefNumber = nextDownloadRefNumber;
	fullAnswerTimestamp = nextFullAnswerTimestamp;
	
	LOG4CXX_DEBUG(loggerPtr, "downloadRefNumber: " << downloadRefNumber << ", tv_sec: " << fullAnswerTimestamp.tv_sec << ", tv_nsec: " << fullAnswerTimestamp.tv_nsec);
	
	return rc;
}

/* DQ122(インストルメント・クラス) リクエスト
 * Query Delta Instrument Class
 */
int32_t JGATE::dq122(buffer_t &buffer, const series_t &series){
	static int64_t downloadRefNumber = -1;
	static time_spec_t fullAnswerTimestamp = {0, 0};
	
	int64_t nextDownloadRefNumber;
	time_spec_t nextFullAnswerTimestamp;
	
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_delta_t{{'D', 'Q', 122}	// transaction_type
				, series	// series
				, segmentNumber			// segment_number_n
				, {}					// filter_2_s
				, downloadRefNumber
				, fullAnswerTimestamp
			}
		);
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Delta Instrument Class QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		char *pos = buffer.data();
		const answer_segment_hdr_t *pAnswer = (answer_segment_hdr_t *)buffer.data();
		pos += sizeof(answer_segment_hdr_t);
		
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		for(int i = 0; i < pAnswer->items_n; i++){
			const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
			pos += sizeof(item_hdr_t);
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			
			int npt = 0;	// ns_price_tick_t index
			const ns_inst_class_basic_t *pInstClassBasic = NULL;
			for(int j = 0; j < pItemHdr->items_n; j++){
				const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
				pos += sizeof(sub_item_hdr);
				
				const string_t stream = to_string(pAnswer->transaction_type, pSubItemHdr->named_struct_n);
				switch(pSubItemHdr->named_struct_n){
					case 37001: {
						const ns_delta_header_t *pDeltaHeader = (ns_delta_header_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pDeltaHeader));
						nextDownloadRefNumber = pDeltaHeader->download_ref_number_q + 1;
						nextFullAnswerTimestamp = pDeltaHeader->full_answer_timestamp;
					} break;
					case 37002: {	// nop
						const ns_remove_t *pRemove= (ns_remove_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pRemove) << " - nop");
					} break;
					case 37101: {
						pInstClassBasic = (ns_inst_class_basic_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstClassBasic));
						/*
						v << *pInstClassBasic;
						*/
						pair->second << *pInstClassBasic;
					} break;
					case 37102: {
						const ns_price_tick_t *pPriceTick = (ns_price_tick_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pPriceTick));
						//v << *pPriceTick;
						/*
						if(0 == npt){
							v.push_back("dec_in_premium");
							v.push_back(to_string(pPriceTick->dec_in_premium_n));
						}
						v.push_back(to_string(npt) + ".step_size");
						v.push_back(to_string(pPriceTick->tick_size.step_size_i));
						v.push_back(to_string(npt) + ".lower_limit");
						v.push_back(to_string(pPriceTick->tick_size.lower_limit_i));
						v.push_back(to_string(npt) + ".upper_limit");
						v.push_back(to_string(pPriceTick->tick_size.upper_limit_i));
						v.push_back(to_string(npt) + ".is_fractions");
						v.push_back(string_t(1, pPriceTick->is_fractions_c));
						*/
						pair->second << *pPriceTick;
						if(0 == npt){
							pair->second["dec_in_premium"] = to_string(pPriceTick->dec_in_premium_n);
						}
						pair->second[to_string(npt) + ".step_size"] = to_string(pPriceTick->tick_size.step_size_i);
						pair->second[to_string(npt) + ".lower_limit"] = to_string(pPriceTick->tick_size.lower_limit_i);
						pair->second[to_string(npt) + ".upper_limit"] = to_string(pPriceTick->tick_size.upper_limit_i);
						pair->second[to_string(npt) + ".is_fractions"] = string_t(1, pPriceTick->is_fractions_c);
						
						npt++;
					} break;
					case 37103: {
						const ns_block_size_t *pBlockSize = (ns_block_size_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pBlockSize));
						/*
						v << *pBlockSize;
						*/
						pair->second << *pBlockSize;
					} break;
					case 37104: {	// nop, not use
						const ns_calc_rule_t *pCalcRule = (ns_calc_rule_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pCalcRule) << " - nop, not use");
					} break;
					case 37105: {	// nop, not use
						const ns_inst_class_secur_t *pInstClassSecur = (ns_inst_class_secur_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstClassSecur) << " - nop, not use");
					} break;
					case 37127: {	// nop, not use
						const ns_inst_class_oat *pInstClassOat = (ns_inst_class_oat_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstClassOat) << " - nop, not use");
					} break;
					default: {	// nop
						LOG4CXX_WARN(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n) << " nop, unknown");
					} break;
				}
				
				pos = end(pSubItemHdr);
			}
			
			/*
			if(0 < npt){
				natsPub.add(v);
			}
			*/
			if(0 < npt){
				natsPub.push(pair);
			}
			
			pos = end(pItemHdr);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	downloadRefNumber = nextDownloadRefNumber;
	fullAnswerTimestamp = nextFullAnswerTimestamp;
	
	LOG4CXX_DEBUG(loggerPtr, "downloadRefNumber: " << downloadRefNumber << ", tv_sec: " << fullAnswerTimestamp.tv_sec << ", tv_nsec: " << fullAnswerTimestamp.tv_nsec);
	
	return rc;
}


/* DQ124
 * Query Delta Instrument Series
 * シリーズ
 */
int32_t JGATE::dq124(buffer_t &buffer, const series_t &series){
	static int64_t downloadRefNumber = -1;
	static time_spec_t fullAnswerTimestamp = {0, 0};
	
	int64_t nextDownloadRefNumber;
	time_spec_t nextFullAnswerTimestamp;
	
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_delta_t{{'D', 'Q', 124}
				, series
				, segmentNumber
				, {}
				, downloadRefNumber
				, fullAnswerTimestamp
			}
		);
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Delta Instrument Series QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		char *pos = buffer.data();
		const answer_segment_hdr_t *pAnswer = (answer_segment_hdr_t *)pos;
		pos += sizeof(answer_segment_hdr_t);
		
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		for(int i = 0; i < pAnswer->items_n; i++){
			const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
			pos += sizeof(item_hdr_t);
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			
			for(int j = 0; j < pItemHdr->items_n; j++){
				const sub_item_hdr *pSubItemHdr = (sub_item_hdr_t *)pos;
				pos += sizeof(sub_item_hdr_t);
				
				const string_t stream = to_string(pAnswer->transaction_type, pSubItemHdr->named_struct_n);
				switch(pSubItemHdr->named_struct_n){
					case 37001: {
						const ns_delta_header_t *pDeltaHeader = (ns_delta_header_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pDeltaHeader));
						nextDownloadRefNumber = pDeltaHeader->download_ref_number_q + 1;
						nextFullAnswerTimestamp = pDeltaHeader->full_answer_timestamp;
					} break;
					case 37002: {	// nop, not use
						const ns_remove_t *pRemove = (ns_remove_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pRemove) << " - nop, remove");
					} break;
					case 37301: {
						const ns_inst_series_basic_t *pInstSeriesBasic = (ns_inst_series_basic_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstSeriesBasic));
						
						/*
						v << *pInstSeriesBasic;
						*/
						pair->second << *pInstSeriesBasic;
					} break;
					case 37302: {
						const ns_inst_series_basic_single_t *pInstSeriesBasicSingle = (ns_inst_series_basic_single_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstSeriesBasicSingle));
						
						/*
						v << *pInstSeriesBasicSingle;
						*/
						pair->second << *pInstSeriesBasicSingle;
					} break;
					case 37303: {	// nop, not use
						const ns_inst_series_power_t *pInstSeriesPower = (ns_inst_series_power_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstSeriesPower) << " - nop, not use");
					} break;
					case 37310: {
						const ns_inst_series_id_t *pInstSeriesId = (ns_inst_series_id_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstSeriesId));
						
						/*
						v << *pInstSeriesId;
						*/
						pair->second << *pInstSeriesId;
					} break;
					default: {
						LOG4CXX_WARN(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n) << " nop, unknown");
					} break;
				}
				
				pos = end(pSubItemHdr);
			}
			
			/*
			if(3 < v.size()){
				natsPub.add(v);
			}
			*/
			if(!pair->second.empty()){
				natsPub.push(pair);
			}
			
			pos = end(pItemHdr);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	downloadRefNumber = nextDownloadRefNumber;
	fullAnswerTimestamp = nextFullAnswerTimestamp;
	
	LOG4CXX_DEBUG(loggerPtr, "downloadRefNumber: " << downloadRefNumber << ", tv_sec: " << fullAnswerTimestamp.tv_sec << ", tv_nsec: " << fullAnswerTimestamp.tv_nsec);
	
	return rc;
}

/* DQ126
 * Query Combo Series
 * コンボシリーズ
 */
int JGATE::dq126(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_combo{{'D', 'Q', 126}
				, series
				, segmentNumber
				, {}
			}
		);
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Combo Series QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		char *pos = buffer.data();
		const answer_segment_hdr_t *pAnswer = (answer_segment_hdr_t *)pos;
		pos += sizeof(answer_segment_hdr_t);
		
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		for(int i = 0; i < pAnswer->items_n; i++){
			const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
			pos += sizeof(item_hdr_t);
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			
			int ncsl = 0;	// ns_ccombo_series_leg_t index
			for(int j = 0; j < pItemHdr->items_n; j++){
				const sub_item_hdr *pSubItemHdr = (sub_item_hdr_t *)pos;
				pos += sizeof(sub_item_hdr_t);
				
				const string_t stream = to_string(pAnswer->transaction_type, pSubItemHdr->named_struct_n);
				switch(pSubItemHdr->named_struct_n){
					case 37301: {
						const ns_inst_series_basic_t *pInstSeriesBasic = (ns_inst_series_basic_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstSeriesBasic));
						
						/*
						v << *pInstSeriesBasic;
						*/
						pair->second << *pInstSeriesBasic;
					} break;
					case 37308: {
						const ns_combo_series_leg_t *pComboSeriesLeg = (ns_combo_series_leg_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pComboSeriesLeg));
						/*
						v.push_back(to_string(ncsl) + ".country");
						v.push_back(to_string((int)pComboSeriesLeg->series.country_c));
						
						v.push_back(to_string(ncsl) + ".market");
						v.push_back(to_string((int)pComboSeriesLeg->series.market_c));
						
						v.push_back(to_string(ncsl) + ".instrument_group");
						v.push_back(to_string((int)pComboSeriesLeg->series.instrument_group_c));
						
						v.push_back(to_string(ncsl) + ".modifier");
						v.push_back(to_string((int)pComboSeriesLeg->series.modifier_c));
						
						v.push_back(to_string(ncsl) + ".commodity");
						v.push_back(to_string(pComboSeriesLeg->series.commodity_n));
						
						v.push_back(to_string(ncsl) + ".expiration_date");
						int expiration_date_n = ((0 == pComboSeriesLeg->series.expiration_date_n) ? 0
							: ((1989 + (pComboSeriesLeg->series.expiration_date_n >> 9)) * 10000)
							+ (((pComboSeriesLeg->series.expiration_date_n & 0b0000000111100000) >> 5) * 100)
							+ (pComboSeriesLeg->series.expiration_date_n & 0b0000000000011111))
						;
						v.push_back(to_string(expiration_date_n));
						
						v.push_back(to_string(ncsl) + ".strike_price");
						v.push_back(to_string(pComboSeriesLeg->series.strike_price_i));
						
						v.push_back(to_string(ncsl) + ".ratio");
						v.push_back(to_string(pComboSeriesLeg->ratio_n));
						
						v.push_back(to_string(ncsl) + ".op_if_buy");
						v.push_back(string_t(1, pComboSeriesLeg->op_if_buy_c));
						
						v.push_back(to_string(ncsl) + ".op_if_sell");
						v.push_back(string_t(1, pComboSeriesLeg->op_if_sell_c));
						*/
						pair->second[to_string(ncsl) + ".country"] = to_string((int)pComboSeriesLeg->series.country_c);
						pair->second[to_string(ncsl) + ".market"] = to_string((int)pComboSeriesLeg->series.market_c);
						pair->second[to_string(ncsl) + ".instrument_group"] = to_string((int)pComboSeriesLeg->series.instrument_group_c);
						pair->second[to_string(ncsl) + ".modifier"] = to_string((int)pComboSeriesLeg->series.modifier_c);
						pair->second[to_string(ncsl) + ".commodity"] = to_string(pComboSeriesLeg->series.commodity_n);
						int expiration_date_n = ((0 == pComboSeriesLeg->series.expiration_date_n) ? 0
							: ((1989 + (pComboSeriesLeg->series.expiration_date_n >> 9)) * 10000)
							+ (((pComboSeriesLeg->series.expiration_date_n & 0b0000000111100000) >> 5) * 100)
							+ (pComboSeriesLeg->series.expiration_date_n & 0b0000000000011111))
						;
						pair->second[to_string(ncsl) + ".expiration_date"] = to_string(expiration_date_n);
						pair->second[to_string(ncsl) + ".strike_price"] = to_string(pComboSeriesLeg->series.strike_price_i);
						pair->second[to_string(ncsl) + ".ratio"] = to_string(pComboSeriesLeg->ratio_n);
						pair->second[to_string(ncsl) + ".op_if_buy"] = string_t(1, pComboSeriesLeg->op_if_buy_c);
						pair->second[to_string(ncsl) + ".op_if_sell"] = string_t(1, pComboSeriesLeg->op_if_sell_c);
						
						ncsl++;
					} break;
					case 37310: {
						const ns_inst_series_id_t *pInstSeriesId = (ns_inst_series_id_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pInstSeriesId));
					} break;
					default: {
						LOG4CXX_WARN(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n) << " nop, unknown");
					} break;
				}
				pos = end(pSubItemHdr);
			}
			/*
			if(0 < ncsl){
				natsPub.add(v);
			}
			*/
			if(0 < ncsl){
				natsPub.push(pair);
			}
			
			pos = end(pItemHdr);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}


/* UQ9
 * Query BI7 Signals sent
 * BI7 再送要求
 * ref: 7.3.5
 */
int JGATE::uq9(buffer_t &buffer, const search_series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		buffer_t query = omniMessage(query_bi7_signals_sent_t{{'U', 'Q', 9}
				, series
				, segmentNumber
				, {}
				, 0
			}
		);
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "BI7 Signals Sent QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_bi7_signals_sent_t *pAnswer = (answer_bi7_signals_sent_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_bi7_signals_sent_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}

/* UQ12
 * Query Business Date
 * 営業日取得要求
 */
int JGATE::uq12(buffer_t &buffer){
	int rc = 0;
	
	buffer_t query = omniMessage(query_business_date_t{{'U', 'Q', 12}
		}
	);
	
	int32_t cstatus, txstat;
	uint32_t tid, oid;
	uint32_t buflen = buffer.capacity();
	cstatus = omniapi_query_ex(omniapiSessionHandle
		, &txstat
		, 1 + ep0
		, (omni_message *)query.data()
		, 1
		, buffer.data()
		, &buflen
		, &tid
		, &oid
	);
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "UQ12 Business Date QUERY failed. - " << omniapiMessage(cstatus));
		return cstatus;
	}
	
	const answer_business_date_t *pAnswer = (answer_business_date_t *)buffer.data();
	LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
	return rc;
}


/* UQ15
 * Query Instrument Status
 * セッション情報_現在のセッション
 */

/*
 * DQ18
 * Non-Trading Days QUERY
 * 祝日取引実施日 取得要求）
 * 3.6
 */
int JGATE::dq18(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		buffer_t query = omniMessage(query_non_trading_days_t{{'D', 'Q', 18}
				, series
				, segmentNumber
				, {}
			}
		);
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "DQ18 Non-Trading Days QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_non_trading_days_t *pAnswer = (answer_non_trading_days_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_non_trading_days_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}


/*
 * 共通ブロードキャスト
 */

/* BI7
 * Signal Information Ready BROADCAST
 * 確定情報
 */
int JGATE::bi7(const info_ready_t &infoReady){
	int rc = 0;
	
	const string_t stream = to_string(infoReady.broadcast_type);
	LOG4CXX_DEBUG(loggerPtr, "[" << stream << "] " << infoReady);
	
	// 次のハートビートのタイミングでRQ62クエリを行う様、キューに入れる
	if(100 == infoReady.info_type_i || 811 == infoReady.info_type_i){
		rq62Queue.push(infoReady);
	}
	
	rc++;
	
	return rc;
}

/* BI9
 * Price Information Heartbeat
 * ハートビート
 */
int JGATE::bi9(const info_heartbeat_t &infoHeartbeat){
	int rc = 0;
	
	const string_t stream = to_string(infoHeartbeat.broadcast_type);
	LOG4CXX_DEBUG(loggerPtr, "[" << stream << "] " << infoHeartbeat);
	
	// HB 1回に付き、1クエリとなるように調整
	
	if(!rq62Queue.empty()){
		buffer_t buffer(MAX_RESPONSE_SIZE);
		
		const info_ready_t &infoReady = rq62Queue.front();
		rc = rq62(buffer, infoReady.series, infoReady.clearing_date_s);
		if(0 > rc){
			// クエリ失敗したので、次回へ回す
			//rq62Queue.push(infoReady);
		}
		
		// IQ42リクエストするように、キューへ詰める
		iq42Queue.push(infoReady);
		
		rq62Queue.pop();
	}else{
		if(!iq42Queue.empty()){
			buffer_t buffer(MAX_RESPONSE_SIZE);
			
			const info_ready_t &infoReady = iq42Queue.front();
			rc = iq42(buffer, infoReady.series, infoReady.clearing_date_s);
			if(0 > rc){
				// クエリ失敗したので、次回へ回す
				//iq42Queue.push(infoReady);
			}
			
			iq42Queue.pop();
		}
	}
	
	return rc;
}

/* BI41
 * Information Status Information BROADCAST
 * セッション */

int JGATE::bi41(const instrument_status_info_t &instrumentStatusInfo){
	int rc = 0;
	
	const string_t stream = to_string(instrumentStatusInfo.broadcast_type);
	for(int i = 0; i < instrumentStatusInfo.items_n; i++){
		const instrument_status_info_item_t &item = instrumentStatusInfo.item[i];
		LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, instrumentStatusInfo.items_n, item));
		
		/*
		vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
		v << item;
		natsPub.add(v);
		*/
		std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
		pair->first = to_string(instrumentStatusInfo.broadcast_type);
		pair->second << item;
		natsPub.push(pair);
	}
	
	return rc;
}

/* BU124
 * Delta Instrument Series Update VIB
 * 銘柄更新情報
 */
int JGATE::bu124(const broadcast_segment_hdr_t &broadcast){
	int rc = 0;
	
	LOG4CXX_DEBUG(loggerPtr, "[" << broadcast << "]");
	
	char *pos = (char *)&broadcast;
	pos += sizeof(broadcast_segment_hdr_t);
	
	for(int i = 0; i < broadcast.items_n; i++){
		const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
		pos += sizeof(item_hdr_t);
		
		/*
		vector_t v({Redis::XADD, to_string(broadcast.broadcast_type), Redis::SYSTEM_TIMESTAMP_ID});
		*/
		std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
		pair->first = to_string(broadcast.broadcast_type);
		
		for(int j = 0; j < pItemHdr->items_n; j++){
			const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
			pos += sizeof(sub_item_hdr_t);
			
			const string_t stream = to_string(broadcast.broadcast_type, pSubItemHdr->named_struct_n);
			switch(pSubItemHdr->named_struct_n){
				case 37001: {
					const ns_delta_header_t *pDeltaHeader = (ns_delta_header_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pDeltaHeader));
				} break;
				case 37002: {
					const ns_remove_t *pRemove = (ns_remove_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pRemove) << " - nop, remove");
				} break;
				case 37301: {
					const ns_inst_series_basic_t *pInstSeriesBasic = (ns_inst_series_basic_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pInstSeriesBasic));
					
					/*
					v << *pInstSeriesBasic;
					*/
					pair->second << *pInstSeriesBasic;
					
					rc++;
				} break;
				case 37302: {
					const ns_inst_series_basic_single_t *pInstSeriesBasicSingle = (ns_inst_series_basic_single_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pInstSeriesBasicSingle));
					
					//v << *pInstSeriesBasicSingle;
				} break;
				case 37303: {	// nop, not use
					const ns_inst_series_power_t *pInstSeriesPower = (ns_inst_series_power_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pInstSeriesPower) << " - nop, not use");
				} break;
				case 37310: {
					const ns_inst_series_id_t *pInstSeriesId = (ns_inst_series_id_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pInstSeriesId));
					
					/*
					//v << *pInstSeriesId;
					*/
					pair->second << *pInstSeriesId;
				} break;
				default: {
					LOG4CXX_WARN(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n) << " nop, unknown");
				} break;
			}
			
			pos = end(pSubItemHdr);
		}
		
		/*
		if(3 < v.size()){
			natsPub.add(v);
		}
		*/
		if(!pair->second.empty()){
			natsPub.push(pair);
		}
		
		pos = end(pItemHdr);
	}
	
	return rc;
}

/* BU126
 * Combo Series Update VIB
 * 銘柄更新情報_コンボ
 * ref: 7.4.5
 */
int JGATE::bu126(const broadcast_segment_hdr_t &broadcast){
	int rc = 0;
	
	LOG4CXX_DEBUG(loggerPtr, "[" << broadcast << "]");
	
	char *pos = (char *)&broadcast;
	pos += sizeof(broadcast_segment_hdr_t);
	
	for(int i = 0; i < broadcast.items_n; i++){
		const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
		pos += sizeof(item_hdr_t);
		
		/*
		vector_t v({Redis::XADD, to_string(broadcast.broadcast_type), Redis::SYSTEM_TIMESTAMP_ID});
		*/
		std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
		pair->first = to_string(broadcast.broadcast_type);
		
		int ncsl = 0;	// ns_combo_series_leg_t index
		for(int j = 0; j < pItemHdr->items_n; j++){
			const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
			pos += sizeof(sub_item_hdr_t);
			
			const string_t stream = to_string(broadcast.broadcast_type, pSubItemHdr->named_struct_n);
			switch(pSubItemHdr->named_struct_n){
				case 37301: {
					const ns_inst_series_basic_t *pInstSeriesBasic = (ns_inst_series_basic_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pInstSeriesBasic));
					
					/*
					v << *pInstSeriesBasic;
					*/
					pair->second << *pInstSeriesBasic;
					
					rc++;
				} break;
				case 37308: {
					const ns_combo_series_leg_t *pComboSeriesLeg = (ns_combo_series_leg_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pComboSeriesLeg));
					
					/*
					v.push_back(to_string(ncsl) + ".country");
					v.push_back(to_string((int)pComboSeriesLeg->series.country_c));
					
					v.push_back(to_string(ncsl) + ".market");
					v.push_back(to_string((int)pComboSeriesLeg->series.market_c));
					
					v.push_back(to_string(ncsl) + ".instrument_group");
					v.push_back(to_string((int)pComboSeriesLeg->series.instrument_group_c));
					
					v.push_back(to_string(ncsl) + ".modifier");
					v.push_back(to_string((int)pComboSeriesLeg->series.modifier_c));
					
					v.push_back(to_string(ncsl) + ".commodity");
					v.push_back(to_string(pComboSeriesLeg->series.commodity_n));
					
					v.push_back(to_string(ncsl) + ".expiration_date");
					int expiration_date_n = ((0 == pComboSeriesLeg->series.expiration_date_n) ? 0
						: ((1989 + (pComboSeriesLeg->series.expiration_date_n >> 9)) * 10000)
						+ (((pComboSeriesLeg->series.expiration_date_n & 0b0000000111100000) >> 5) * 100)
						+ (pComboSeriesLeg->series.expiration_date_n & 0b0000000000011111))
					;
					v.push_back(to_string(expiration_date_n));
					
					v.push_back(to_string(ncsl) + ".strike_price");
					v.push_back(to_string(pComboSeriesLeg->series.strike_price_i));
					
					v.push_back(to_string(ncsl) + ".ratio");
					v.push_back(to_string(pComboSeriesLeg->ratio_n));
					
					v.push_back(to_string(ncsl) + ".op_if_buy");
					v.push_back(string_t(1, pComboSeriesLeg->op_if_buy_c));
					
					v.push_back(to_string(ncsl) + ".op_if_sell");
					v.push_back(string_t(1, pComboSeriesLeg->op_if_sell_c));
					*/
					pair->second[to_string(ncsl) + ".country"] = to_string((int)pComboSeriesLeg->series.country_c);
					pair->second[to_string(ncsl) + ".market"] = to_string((int)pComboSeriesLeg->series.market_c);
					pair->second[to_string(ncsl) + ".instrument_group"] = to_string((int)pComboSeriesLeg->series.instrument_group_c);
					pair->second[to_string(ncsl) + ".modifier"] = to_string((int)pComboSeriesLeg->series.modifier_c);
					pair->second[to_string(ncsl) + ".commodity"] = to_string(pComboSeriesLeg->series.commodity_n);
					int expiration_date_n = ((0 == pComboSeriesLeg->series.expiration_date_n) ? 0
						: ((1989 + (pComboSeriesLeg->series.expiration_date_n >> 9)) * 10000)
						+ (((pComboSeriesLeg->series.expiration_date_n & 0b0000000111100000) >> 5) * 100)
						+ (pComboSeriesLeg->series.expiration_date_n & 0b0000000000011111))
					;
					pair->second[to_string(ncsl) + ".expiration_date"] = to_string(expiration_date_n);
					pair->second[to_string(ncsl) + ".strike_price"] = to_string(pComboSeriesLeg->series.strike_price_i);
					pair->second[to_string(ncsl) + ".ratio"] = to_string(pComboSeriesLeg->ratio_n);
					pair->second[to_string(ncsl) + ".op_if_buy"] = string_t(1, pComboSeriesLeg->op_if_buy_c);
					pair->second[to_string(ncsl) + ".op_if_sell"] = string_t(1, pComboSeriesLeg->op_if_sell_c);
					
					ncsl++;
					
					rc++;
				} break;
				case 37310: {
					const ns_inst_series_id_t *pInstSeriesId = (ns_inst_series_id_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pInstSeriesId));
					
				} break;
				default: {
					LOG4CXX_WARN(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n) << " nop, unknown");
				} break;
			}
			
			pos = end(pSubItemHdr);
		}
		
		/*
		if(0 < ncsl){
			natsPub.add(v);
		}
		*/
		if(0 < ncsl){
			natsPub.push(pair);
		}
		
		pos = end(pItemHdr);
	}
	
	return rc;
}

/*
 * 共通トランザクション
 */

/* UI1
 * Application Status
 * ユーザレディ
 */
int32_t JGATE::ui1(buffer_t &buffer, const series_t &series){
	int32_t cstatus, txstat;
	uint32_t tid, oid;
	
	// ユーザーレディ
	buffer_t query = omniMessage(application_status_t{{'U', 'I', 1}
			, series
			, 1
		}
	);
	
	omni_message *pOmniMessage = (omni_message *)query.data();
	cstatus = omniapi_tx_ex(omniapiSessionHandle
		, &txstat
		, ep0
		, &pOmniMessage
		, &tid
		, &oid
	);	// blocking
	
	const char *pos = query.data();
	pos += sizeof(omni_message);
	const application_status_t *pApplicationStatus = (application_status_t *)pos;
	
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "Application Status TRANSACTION failed. - " << omniapiMessage(cstatus));
	}else{
		LOG4CXX_INFO(loggerPtr, "Application Status TRANSACTION success. - " << pApplicationStatus->transaction_type << ", series: " << pApplicationStatus->series << ", application_status: " << pApplicationStatus->application_status_i);
	}
	
	return cstatus;
}


/*
 * 相場ブロードキャスト
 */

/* BD70, TradeTicker VIB
 * Deals in the Market BROADCAST
 * 価格情報
 * ref: 7.6.1
 */
int JGATE::bd70(const broadcast_hdr_t &broadcast){
	int rc = 0;
	
	LOG4CXX_DEBUG(loggerPtr, "[" << broadcast << "]");
	
	char *pos = (char *)&broadcast;
	pos += sizeof(broadcast_hdr_t);
	
	/*
	vector_t v({Redis::XADD, to_string(broadcast.broadcast_type), Redis::SYSTEM_TIMESTAMP_ID});
	*/
	std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
	pair->first = to_string(broadcast.broadcast_type);
	
	int htt = 0;	// half_trade_ticker_t index
	for(int i = 0; i < broadcast.items_n; i++){
		const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
		pos += sizeof(sub_item_hdr_t);
		
		const string_t stream = to_string(broadcast.broadcast_type, pSubItemHdr->named_struct_n);
		switch(pSubItemHdr->named_struct_n){
			case 34401: {
				const basic_trade_ticker_t *pBasicTradeTicker = (basic_trade_ticker_t *)pos;
				LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, *pBasicTradeTicker));
				
				/*
				v << *pBasicTradeTicker;
				*/
				pair->second << *pBasicTradeTicker;
				
			} break;
			case 34402: {	// nop, not use
				const extended_trade_ticker_t *pExtendedTradeTicker = (extended_trade_ticker_t *)pos;
				LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, *pExtendedTradeTicker) << " - nop, not use");
			} break;
			case 34403: {
				// J-NET 取引約定時の付加情報
				const trade_report_trade_ticker_t *pTradeReportTradeTicker = (trade_report_trade_ticker_t *)pos;
				LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, *pTradeReportTradeTicker));
				
				/*
				v << *pTradeReportTradeTicker;
				*/
				pair->second << *pTradeReportTradeTicker;
				
			} break;
			case 34404: {	// nop, not use
				const fixed_income_trade_ticker_t *pFixedIncomeTradeTicker = (fixed_income_trade_ticker_t *)pos;
				LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, *pFixedIncomeTradeTicker) << " - nop, not use");
			} break;
			case 34405: {
				// 約定時付加情報
				const half_trade_ticker_t *pHalfTradeTicker = (half_trade_ticker_t *)pos;
				LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, *pHalfTradeTicker));
				
				stringstream_t ss;
				for(int i = 0; i < (int)sizeof(pHalfTradeTicker->trading_code.country_id_s); i++){
					ss << std::hex << std::setw(2) << std::setfill('0') << (int)pHalfTradeTicker->trading_code.country_id_s[i];
				}
				ss << "-";
				for(int i = 0; i < (int)sizeof(pHalfTradeTicker->trading_code.ex_customer_s); i++){
					ss << std::hex << std::setw(2) << std::setfill('0') << (int)pHalfTradeTicker->trading_code.ex_customer_s[i];
				}
				ss << "-";
				for(int i = 0; i < (int)sizeof(pHalfTradeTicker->trading_code.user_id_s); i++){
					ss << std::hex << std::setw(2) << std::setfill('0') << (int)pHalfTradeTicker->trading_code.user_id_s[i];
				}
				/*
				v.push_back(to_string(htt) + ".trading_code");
				v.push_back(ss.str().c_str());
				
				v.push_back(to_string(htt) + ".trade_quantity");
				v.push_back(to_string(pHalfTradeTicker->trade_quantity_i));
				
				v.push_back(to_string(htt) + ".block");
				v.push_back(to_string(pHalfTradeTicker->block_n));
				
				v.push_back(to_string(htt) + ".bid_or_ask");
				v.push_back(to_string((int)pHalfTradeTicker->bid_or_ask_c));
				
				v.push_back(to_string(htt) + ".deal_source");
				v.push_back(to_string((int)pHalfTradeTicker->deal_source_c));
				*/
				pair->second[to_string(htt) + ".trading_code"] = ss.str();
				pair->second[to_string(htt) + ".trade_quantity"] = to_string(pHalfTradeTicker->trade_quantity_i);
				pair->second[to_string(htt) + ".block"] = to_string(pHalfTradeTicker->block_n);
				pair->second[to_string(htt) + ".bid_or_ask"] = to_string((int)pHalfTradeTicker->bid_or_ask_c);
				pair->second[to_string(htt) + ".deal_source"] = to_string((int)pHalfTradeTicker->deal_source_c);
				
				htt++;
			} break;
			default: {
				LOG4CXX_WARN(loggerPtr, logfmt(stream, i, broadcast.items_n) << " nop, unknown");
			} break;
		}
		pos = end(pSubItemHdr);
	}
	/*
	if(3 < v.size()){
		natsPub.add(v);
	}
	*/
	if(!pair->second.empty()){
		natsPub.push(pair);
	}
	
	return rc;
}

/* BD2
 * Edited Price Information VIB
 * 四本値
 * ref: 7.6.5
 */
int JGATE::bd2(const broadcast_hdr &broadcast){
	int rc = 0;
	
	LOG4CXX_INFO(loggerPtr, "[" << broadcast << "]");
	
	char *pos = (char *)&broadcast;
	pos += sizeof(broadcast_hdr_t);
	
	for(int i = 0; i < broadcast.items_n; i++){
		const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
		pos += sizeof(item_hdr_t);
		
		const market_info_series_t *pMarketInfoSeries = NULL;
		for(int j = 0; j < pItemHdr->items_n; j++){
			const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
			pos += sizeof(sub_item_hdr_t);
			
			const string_t stream = to_string(broadcast.broadcast_type, pSubItemHdr->named_struct_n);
			switch(pSubItemHdr->named_struct_n){
				case 33038: {
					// 個別銘柄情報, 指数情報, SQ値情報(ミニ長期国債除く), SQ値情報(ミニ長期国債)
					pMarketInfoSeries = (market_info_series_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pMarketInfoSeries));
				} break;
				case 33043: {	// nop, not use
					// 個別銘柄情報, 指数情報, SQ値情報(ミニ長期国債除く), SQ値情報(ミニ長期国債)
					const market_info_reason_t *pMarketInfoReson = (market_info_reason_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pMarketInfoReson) << " - nop, not use");
				} break;
				case 33034: {
					// 個別銘柄情報, SQ値情報(ミニ長期国債)
					const market_info_base_t *pMarketInfoBase = (market_info_base_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pMarketInfoBase));
					
					if(NULL != pMarketInfoSeries){
						/*
						vector_t v({Redis::XADD, "BD2@MIB", Redis::SYSTEM_TIMESTAMP_ID});
						v << *pMarketInfoSeries;
						v << *pMarketInfoBase;
						natsPub.add(v);
						*/
						std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
						pair->first = "BD2@MIB";
						pair->second << *pMarketInfoSeries;
						pair->second << *pMarketInfoBase;
						natsPub.push(pair);
						
					}
				} break;
				case 33040: {
					// 指数情報, SQ値情報(ミニ長期国債除く)
					const market_info_index_t *pMarketInfoIndex = (market_info_index_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pMarketInfoIndex));
					
					if(NULL != pMarketInfoSeries){
						/*
						vector_t v({Redis::XADD, "BD2@MII", Redis::SYSTEM_TIMESTAMP_ID});
						v << *pMarketInfoSeries;
						v << *pMarketInfoIndex;
						natsPub.add(v);
						*/
						std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
						pair->first = "BD2@MII";
						pair->second << *pMarketInfoSeries;
						pair->second << *pMarketInfoIndex;
						natsPub.push(pair);
						
					}
				} break;
				case 33047: {	// nop, not use
					const market_info_oseu_t *pMarketInfoOseu = (market_info_oseu_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pMarketInfoOseu) << " - nop, not use");
				} break;
				case 33031: {	// nop, not use
					// 個別銘柄
					const ob_levels_closing_t *pObLevelsClosing = (ob_levels_closing_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pObLevelsClosing) << " - nop, not use");
				} break;
				default: {
					LOG4CXX_WARN(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n) << " nop, unkown named struct");
				} break;
			}
			
			pos = end(pSubItemHdr);
		}
		
		pos = end(pItemHdr);
	}
	
	return rc;
}

/* BL51
 * Price Limit Update BROADCAST
 * 制限値幅
 */
int JGATE::bl51(const limit_change_t &limitChange){
	int rc = 0;
	
	LOG4CXX_INFO(loggerPtr, "[" << limitChange << "]");
	
	const string_t stream = to_string(limitChange.broadcast_type);
	for(int i = 0; i < limitChange.items_n; i++){
		const limit_change_item_t &item = limitChange.item[i];
		LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, limitChange.items_n, item));
		
		/*
		vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
		v << item;
		natsPub.add(v);
		*/
		std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
		pair->first = to_string(limitChange.broadcast_type);
		pair->second << item;
		natsPub.push(pair);
	}
	
	return rc;
}

/* BL52
 * DCB Reference Price Update BROADCAST
 * DCB基準値段
 */
int JGATE::bl52(const limit_change_t &limitChange){
	int rc = 0;
	
	LOG4CXX_INFO(loggerPtr, "[" << limitChange << "]");
	
	const string_t stream = to_string(limitChange.broadcast_type);
	for(int i = 0; i < limitChange.items_n; i++){
		const limit_change_item_t &item = limitChange.item[i];
		LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, limitChange.items_n, item));
		
		/*
		vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
		v << item;
		natsPub.add(v);
		*/
		std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
		pair->first = to_string(limitChange.broadcast_type);
		pair->second << item;
		natsPub.push(pair);
	}
	
	return rc;
}

/* BO16
 * Edited Price Depth VIB
 * 気配情報_10本
 */
int JGATE::bo16(const broadcast_hdr_t &broadcast){
	int rc = 0;
	
	LOG4CXX_DEBUG(loggerPtr, "[" << broadcast << "]");
	
	char *pos = (char *)&broadcast;
	pos += sizeof(broadcast_hdr_t);
	
	for(int i = 0; i < broadcast.items_n; i++){
		const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
		pos += sizeof(item_hdr);
		
		bool doBid = false;
		bool doAsk = false;
		auto itBid = bidCache.end();
		auto itAsk = askCache.end();
		bool skip = false;
		for(int j = 0; j < pItemHdr->items_n; j++){
			const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
			pos += sizeof(sub_item_hdr_t);
			
			const string_t stream = to_string(broadcast.broadcast_type, pSubItemHdr->named_struct_n);
			switch(pSubItemHdr->named_struct_n){
				case 33050: {
					const price_depth_series_t *pPriceDepthSeries = (price_depth_series_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pPriceDepthSeries));
					
					itBid = bidCache.find(*pPriceDepthSeries);
					if(std::end(bidCache) == itBid){
						auto it = bidCache.insert(std::make_pair(*pPriceDepthSeries, pdwv_t{}));
						itBid = it.first;
					}else if(itBid->first.synchronization_number_u > pPriceDepthSeries->synchronization_number_u){
						skip = true;
					}
					
					itAsk = askCache.find(*pPriceDepthSeries);
					if(std::end(askCache) == itAsk){
						auto it = askCache.insert(std::make_pair(*pPriceDepthSeries, pdwv_t{}));
						itAsk = it.first;
					}else if(itAsk->first.synchronization_number_u > pPriceDepthSeries->synchronization_number_u){
						skip = true;
					}
					
					if(!skip){
						const_cast<price_depth_series_t &>(itBid->first).synchronization_number_u = pPriceDepthSeries->synchronization_number_u;
						const_cast<price_depth_series_t &>(itAsk->first).synchronization_number_u = pPriceDepthSeries->synchronization_number_u;
					}
				} break;
				case 33051: {	// nop, not use
					const price_depth_t *pPriceDepth = (price_depth *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pPriceDepth) << " - nop, not use");
				} break;
				case 33052: {
					const price_depth_with_volume_t *pPriceDepthWithVolume = (price_depth_with_volume_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pPriceDepthWithVolume));
					
					if(!skip){
						if(isBid(*pPriceDepthWithVolume)){
							cache(itBid->second, *pPriceDepthWithVolume);
							doBid = true;
						}else if(isAsk(*pPriceDepthWithVolume)){
							cache(itAsk->second, *pPriceDepthWithVolume);
							doAsk = true;
						}
					}
					
				} break;
				case 33053: {	// nop, not use
					const price_depth_with_volume_orders_t *pPriceDepthWithVolumeOrders = (price_depth_with_volume_orders_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pPriceDepthWithVolumeOrders) << " - nop, not use");
				} break;
				case 33056: {
					const price_depth_delete_levels_t *pPriceDepthDeleteLevels = (price_depth_delete_levels_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pPriceDepthDeleteLevels));
					
					if(!skip){
						if(isBid(*pPriceDepthDeleteLevels)){
							cache(itBid->second, *pPriceDepthDeleteLevels);
							doBid = true;
						}else if(isAsk(*pPriceDepthDeleteLevels)){
							cache(itAsk->second, *pPriceDepthDeleteLevels);
							doAsk = true;
						}
					}
				} break;
				default: {
					LOG4CXX_WARN(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n) << " nop, unknown");
				} break;
			}
			
			pos = end(pSubItemHdr);
		}
		
		if(!skip){
			if(doBid && std::end(bidCache) != itBid){
				if(itBid->second.size() > itBid->first.premium_levels_c){
					itBid->second.resize(itBid->first.premium_levels_c);
				}
				
				int position = 0;
				for(auto it = itBid->second.begin(); it != itBid->second.end(); it++){
					it->price_depth_position_c = position;
					LOG4CXX_DEBUG(loggerPtr, "BID[" << itBid->first.series << ", " << position++ << "] " << *it);
				}
				/*
				vector_t v{Redis::XADD, "BO16@BID", Redis::SYSTEM_TIMESTAMP_ID};
				v << itBid->first;
				v << itBid->second;
				natsPub.add(v);
				*/
				std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
				pair->first = "BO16@BID";
				pair->second << itBid->first;
				pair->second << itBid->second;
				natsPub.push(pair);
				
			}
			if(doAsk && std::end(askCache) != itAsk){
				if(itAsk->second.size() > itAsk->first.premium_levels_c){
					itAsk->second.resize(itAsk->first.premium_levels_c);
				}
				
				int position = 0;
				for(auto it = itAsk->second.begin(); it != itAsk->second.end(); it++){
					it->price_depth_position_c = position;
					LOG4CXX_DEBUG(loggerPtr, "ASK[" << itAsk->first.series << ", " << position++ << "] " << *it);
				}
				/*
				vector_t v{Redis::XADD, "BO16@ASK", Redis::SYSTEM_TIMESTAMP_ID};
				v << itAsk->first;
				v << itAsk->second;
				natsPub.add(v);
				*/
				std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
				pair->first = "BO16@ASK";
				pair->second << itAsk->first;
				pair->second << itAsk->second;
				natsPub.push(pair);
			}
		}
		
		pos = end(pItemHdr);
	}
	
	return rc;
}

/* EB10
 * Settlement and volatility broadcast VIB
 * 確定清算数値
 */
int JGATE::eb10(const broadcast_hdr_t &broadcast){
	int rc = 0;
	
	LOG4CXX_DEBUG(loggerPtr, "[" << broadcast << "]");
	
	char *pos = (char *)&broadcast;
	pos += sizeof(broadcast_hdr_t);
	
	for(int i = 0; i < broadcast.items_n; i++){
		const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
		pos += sizeof(item_hdr);
		
		for(int j = 0; j < pItemHdr->items_n; j++){
			const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
			pos += sizeof(sub_item_hdr_t);
			
			const string_t stream = to_string(broadcast.broadcast_type, pSubItemHdr->named_struct_n);
			switch(pSubItemHdr->named_struct_n){
				case 20057: {
					const price_vola_settl_item_t *pPriceVolaSettlItem = (price_vola_settl_item_t *)pos;
					LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n, *pPriceVolaSettlItem));
					
					/*
					vector_t v({Redis::XADD, to_string(broadcast.broadcast_type), Redis::SYSTEM_TIMESTAMP_ID});
					v << *pPriceVolaSettlItem;
					natsPub.add(v);
					*/
					std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
					pair->first = to_string(broadcast.broadcast_type);
					pair->second << *pPriceVolaSettlItem;
					natsPub.push(pair);
				} break;
				default: {
					LOG4CXX_WARN(loggerPtr, logfmt(stream, i, broadcast.items_n, j, pItemHdr->items_n) << " nop, unknown");
				} break;
			}
			
			pos = end(pSubItemHdr);
		}
		
		pos = end(pItemHdr);
	}
	
	return rc;
}


/*
 * 相場クエリ
 */
/* IQ21
 * Query Total Price Depth
 * ベースライン
 * ref: 7.7.1 / 7.7.2
 */
int JGATE::iq21(buffer_t &buffer, const series_t &series){
	int rc = 0;
	buffer_t query(128);	// 48以上
	
	uint16_t segmentNumber = 0;
	series_t seriesNext = {0, 0, 0, 0, 0, 0, 0};
	int instance = -1;
	int instance_next = -1;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		char *pos = query.data();
		omni_message *pMessage = (omni_message *)pos;
		pos += sizeof(omni_message);
		query_hdr_t *pQueryHdr = (query_hdr_t *)pos;
		pQueryHdr->transaction_type = {'I', 'Q', 21};
		pQueryHdr->series = seriesNext;
		pQueryHdr->items_n = 2;
		pMessage->length_u = pQueryHdr->size_n = sizeof(query_hdr_t) + sizeof(sub_item_hdr_t) + sizeof(ob_levels_query_data_t) + sizeof(sub_item_hdr_t) + sizeof(ob_levels_id_t);	// 48
		pos += sizeof(query_hdr_t);
		
		sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
		pSubItemHdr->named_struct_n = 33020;
		pSubItemHdr->size_n = sizeof(sub_item_hdr_t) + sizeof(ob_levels_query_data_t);	// 8
		pos += sizeof(sub_item_hdr);
		
		ob_levels_query_data_t *pObLevelsQueryData = (ob_levels_query_data_t *)pos;
		pObLevelsQueryData->segment_number_n = segmentNumber;
		pos += sizeof(ob_levels_query_data_t);
		
		pSubItemHdr = (sub_item_hdr_t *)pos;
		pSubItemHdr->named_struct_n = 33002;
		pSubItemHdr->size_n = sizeof(sub_item_hdr_t) + sizeof(ob_levels_id_t);	// 20
		pos += sizeof(sub_item_hdr_t);
		
		ob_levels_id_t *pObLevelsId = (ob_levels_id_t *)pos;
		pObLevelsId->series = series;
		pObLevelsId->block_n = 0;
		
		//pMessage->length_u = 48;
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Total Price Depth VIB failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		pos = (char *)buffer.data();
		const answer_hdr_t *pAnswer = (answer_hdr_t *)pos;
		pos += sizeof(answer_hdr_t);
		
		for(int i = 0; i < pAnswer->items_n; i++){
			const item_hdr_t *pItemHdr = (item_hdr_t *)pos;
			pos += sizeof(item_hdr);
			
			const price_depth_series_t *pPriceDepthSeries = NULL;
			auto itBid = bidCache.end();
			auto itAsk = askCache.end();
			bool skip = false;
			for(int j = 0; j < pItemHdr->items_n; j++){
				const sub_item_hdr_t *pSubItemHdr = (sub_item_hdr_t *)pos;
				pos += sizeof(sub_item_hdr_t);
				
				const string_t stream = to_string(pAnswer->transaction_type, pSubItemHdr->named_struct_n);
				switch(pSubItemHdr->named_struct_n){
					case 33050: {
						pPriceDepthSeries = (price_depth_series_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pPriceDepthSeries));
						
						itBid = bidCache.find(*pPriceDepthSeries);
						if(std::end(bidCache) == itBid){
							auto it = bidCache.insert(std::make_pair(*pPriceDepthSeries, pdwv_t{}));
							itBid = it.first;
						}else{
							itBid->second.clear();
						}
						
						itAsk = askCache.find(*pPriceDepthSeries);
						if(std::end(askCache) == itAsk){
							auto it = askCache.insert(std::make_pair(*pPriceDepthSeries, pdwv_t{}));
							itAsk = it.first;
						}else{
							itAsk->second.clear();
						}
						
						const_cast<price_depth_series_t &>(itBid->first).synchronization_number_u = pPriceDepthSeries->synchronization_number_u;
						const_cast<price_depth_series_t &>(itAsk->first).synchronization_number_u = pPriceDepthSeries->synchronization_number_u;
					} break;
					case 33051: {	// nop, not use
						const price_depth_t *pPriceDepth = (price_depth_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pPriceDepth) << " - nop, not use");
					} break;
					case 33052: {
						const price_depth_with_volume_t *pPriceDepthWithVolume = (price_depth_with_volume_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pPriceDepthWithVolume));
						
						if(!skip){
							if(isBid(*pPriceDepthWithVolume)){
								rc = cache(itBid->second, *pPriceDepthWithVolume);
							}else if(isAsk(*pPriceDepthWithVolume)){
								rc = cache(itAsk->second, *pPriceDepthWithVolume);
							}
						}
					} break;
					case 33053: {	// nop, not use
						const price_depth_with_volume_orders_t *pPriceDepthWithVolumeOrders = (price_depth_with_volume_orders_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pPriceDepthWithVolumeOrders) << " - nop, not use");
					} break;
					case 33034: {
						const market_info_base_t *pMarketInfoBase = (market_info_base_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pMarketInfoBase));
						
						if(NULL != pPriceDepthSeries){
							/*
							vector_t v({Redis::XADD, "IA21@MIB", Redis::SYSTEM_TIMESTAMP_ID});
							v << *pPriceDepthSeries;
							v << *pMarketInfoBase;
							natsPub.add(v);
							*/
							std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
							pair->first = "IA21@MIB";
							pair->second << *pPriceDepthSeries;
							pair->second << *pMarketInfoBase;
							natsPub.push(pair);
						}
					} break;
					case 33040: {
						const market_info_index_t *pMarketInfoIndex = (market_info_index_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pMarketInfoIndex));
						
						if(NULL != pPriceDepthSeries){
							/*
							vector_t v({Redis::XADD, "IA21@MII", Redis::SYSTEM_TIMESTAMP_ID});
							v << *pPriceDepthSeries;
							v << *pMarketInfoIndex;
							natsPub.add(v);
							*/
							std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
							pair->first = "IA21@MII";
							pair->second << *pPriceDepthSeries;
							pair->second << *pMarketInfoIndex;
							natsPub.push(pair);
						}
					} break;
					case 33047: {	// nop, not use
						const market_info_oseu_t *pMarketInfoOseu = (market_info_oseu_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pMarketInfoOseu) << " - nop, not use");
					} break;
					case 33031: {	// nop, not use
						const ob_levels_closing_t *pObLevelsClosing = (ob_levels_closing_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pObLevelsClosing) << " - nop, not use");
					} break;
					case 33032: {
						const ob_levels_next_query_t *pObLevelsNextQuery = (ob_levels_next_query_t *)pos;
						LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n, *pObLevelsNextQuery));
						if(-1 == instance){
							instance = (int)pObLevelsNextQuery->instance_c;
						}
						instance_next = (int)pObLevelsNextQuery->instance_next_c;
						
						seriesNext = to_series(pObLevelsNextQuery->series_next);
						segmentNumber = pObLevelsNextQuery->segment_number_n;
					} break;
					default: {
						LOG4CXX_WARN(loggerPtr, logfmt(stream, i, pAnswer->items_n, j, pItemHdr->items_n) << " nop, unknown");
					}
				}
				
				pos = end(pSubItemHdr);
			}
			
			if(std::end(bidCache) != itBid){
				/*
				vector_t v{Redis::XADD, "IA21@BID", Redis::SYSTEM_TIMESTAMP_ID};
				v << itBid->first;
				v << itBid->second;
				natsPub.add(v);
				*/
				std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
				pair->first = "IA21@BID";
				pair->second << itBid->first;
				pair->second << itBid->second;
				natsPub.push(pair);
			}
			if(std::end(askCache) != itAsk){
				/*
				vector_t v{Redis::XADD, "IA21@ASK", Redis::SYSTEM_TIMESTAMP_ID};
				v << itAsk->first;
				v << itAsk->second;
				natsPub.add(v);
				*/
				std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
				pair->first = "IA21@ASK";
				pair->second << itAsk->first;
				pair->second << itAsk->second;
				natsPub.push(pair);
			}
			
			pos = end(pItemHdr);
		}
		
	}while((instance != instance_next || 0 != segmentNumber) && seriesNext != series_t{0, 0, 0, 0, 0, 0, 0});
	
	return rc;
}

/* IQ42
 * Query Daily Trade Stat
 * 業務統計
 */
int32_t JGATE::iq42(buffer_t &buffer, const series_t &series, const char *date){
	int rc = 0;
	
	char ymd[8] = {};
	if(NULL != date){
		std::strncpy(ymd, date, sizeof(ymd));
	}
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		buffer_t query = omniMessage(query_trade_statistics{{'I', 'Q', 42}
			, series
			, segmentNumber
			, {ymd[0], ymd[1], ymd[2], ymd[3], ymd[4], ymd[5], ymd[6], ymd[7]}
			, {}
		});
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, 4 + ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "IQ42 Trade Statistics QUERY failed. - " << omniapiMessage(cstatus) << ", series: " << series << ", date: " << std::string(ymd, 8));
			return cstatus;
		}
		
		const answer_trade_statistics_t *pAnswer = (answer_trade_statistics_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_trade_statistics_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}


/* IQ2147
 * Supervision Reference Price QUERY
 * 基準値段
 */
int32_t JGATE::iq2147(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_ref_price_trans_t{{'I', 'Q', 2147}
				, series
				, segmentNumber
				, {}
		});
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, 1 + ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "IQ2147 Supervision Reference Price QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_ref_price_trans_t *pAnswer = (answer_ref_price_trans_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_ref_price_trans_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}


/* ML1
 * Query Limit Trans
 * 制限値幅
 */
int32_t JGATE::ml1(buffer_t &buffer, const series_t &series){
	int rc = 0;
	
	series_t querySeries = series;
	do{
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		
		buffer_t query = omniMessage(query_limit_trans_t{{'M', 'L', 1}
				, querySeries
				, 0
				, {}
			}
		);
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "Query Limit Trans QUERY failed. - " << omniapiMessage(cstatus));
			return cstatus;
		}
		
		const answer_limit_t *pAnswer = (answer_limit_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_limit_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, to_string(pAnswer->transaction_type), Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		querySeries = pAnswer->series;
	}while(querySeries != series_t{0, 0, 0, 0, 0, 0, 0});
	
	return rc;
}

/* RQ62
 * Query Settlement Price and Volatility
 * 清算数値
 */
int32_t JGATE::rq62(buffer_t &buffer, const series_t &series, const char *date){
	int rc = 0;
	
	char ymd[8] = {};
	if(NULL != date){
		std::strncpy(ymd, date, sizeof(ymd));
	}
	
	uint16_t segmentNumber = 0;
	do{
		segmentNumber++;
		
		int32_t cstatus, txstat;
		uint32_t tid, oid;
		buffer_t query = omniMessage(query_price_vola_settl_t{{'R', 'Q', 62}
				, series
				, segmentNumber
				, {ymd[0], ymd[1], ymd[2], ymd[3], ymd[4], ymd[5], ymd[6], ymd[7]}
				, {}
		});
		
		uint32_t buflen = buffer.capacity();
		cstatus = omniapi_query_ex(omniapiSessionHandle
			, &txstat
			, 4 + ep0
			, (omni_message *)query.data()
			, 1
			, buffer.data()
			, &buflen
			, &tid
			, &oid
		);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "RQ62 Settlement price and volatility QUERY failed. - " << omniapiMessage(cstatus) << ", series: " << series << ", date: " << std::string(ymd, 8));
			return cstatus;
		}
		
		const answer_price_vola_settl_t *pAnswer = (answer_price_vola_settl_t *)buffer.data();
		LOG4CXX_DEBUG(loggerPtr, "[" << *pAnswer << "]");
		
		const string_t stream = to_string(pAnswer->transaction_type);
		for(int i = 0; i < pAnswer->items_n; i++){
			const answer_price_vola_settl_item_t &item = pAnswer->item[i];
			LOG4CXX_TRACE(loggerPtr, logfmt(stream, i, pAnswer->items_n, item));
			
			/*
			vector_t v({Redis::XADD, stream, Redis::SYSTEM_TIMESTAMP_ID});
			v << item;
			natsPub.add(v);
			*/
			std::shared_ptr<pair_t> pair = std::make_shared<pair_t>();
			pair->first = to_string(pAnswer->transaction_type);
			pair->second << item;
			natsPub.push(pair);
		}
		
		segmentNumber = pAnswer->segment_number_n;
	}while(0 != segmentNumber);
	
	return rc;
}


/*
 *
 */

/*
inline bool operator == (const broadcast_type_t &lhs, const broadcast_type_t &rhs){
	return lhs.central_module_c == rhs.central_module_c
		&& lhs.server_type_c == rhs.server_type_c
		&& lhs.transaction_number_n == rhs.transaction_number_n
	;
}
*/

//tbb::concurrent_queue<buffer_t> workerQueue;
//tbb::concurrent_bounded_queue<buffer_t> workerQueue;
#define BROADCAST(c, s, t) ((c << 24) | (s << 16) | t)

void JGATE::processParser(void){
	while(isRunning){
		try{
			buffer_t buffer;
			
			workerQueue.pop(buffer);	// blocking pop
			char *pos = buffer.data();
			
			subscribed_event_t *pSubscribedEvent = (subscribed_event_t *)pos;
			
			while(0 < pSubscribedEvent->evelen_n){
				pos += sizeof(subscribed_event_t);
				
				int rc = 0;
				
				const broadcast_type_t &broadcastType = *(broadcast_type_t *)pos;
				
				switch(BROADCAST(broadcastType.central_module_c, broadcastType.server_type_c, broadcastType.transaction_number_n)){
					/* ネットワーク状況イベント */
					case BROADCAST('B', 'N', 1): {	// ネットワーク状況通知
					} break;
					case BROADCAST('B', 'N', 2): {	// 新規取得可能サブスクリプション通知
					} break;
					case BROADCAST('B', 'N', 3): {	// 帯域制限ネットワークイベント(Not Use)
					} break;
					case BROADCAST('B', 'N', 4): {	// ネットワークイベント
					} break;
					case BROADCAST('B', 'N', 5): {	// キャッシュデータネットワークイベント(Not Use)
					} break;
					
					/* 共通ブロードキャスト */
					case BROADCAST('B', 'I', 7): {	// 確定情報
						rc = bi7(*(info_ready_t *)pos);
						
					} break;
					case BROADCAST('B', 'I', 9): {	// ハートビート
						rc = bi9(*(info_heartbeat_t *)pos);
						
					} break;
					case BROADCAST('B', 'I', 41): {	// セッション
						rc = bi41(*(instrument_status_info_t *)pos);
						
					} break;
					case BROADCAST('B', 'U', 124): {	// 銘柄更新情報
						rc = bu124(*(broadcast_segment_hdr_t *)pos);
						
					} break;
					case BROADCAST('B', 'U', 126): {	// 銘柄更新情報_コンボ
						rc = bu126(*(broadcast_segment_hdr_t *)pos);
						
					} break;
					
					/* 相場ブロードキャスト */
					case BROADCAST('B', 'D', 70): {	// 価格情報
						rc = bd70(*(broadcast_hdr_t *)pos);
						
					} break;
					case BROADCAST('B', 'D', 2): {	// 四本値
						rc = bd2(*(broadcast_hdr_t *)pos);
						
					} break;
					case BROADCAST('B', 'L', 51): {	// 制限値幅
						rc = bl51(*(limit_change_t *)pos);
						
					} break;
					case BROADCAST('B', 'L', 52): {	// DCB基準値段
						rc = bl52(*(limit_change_t *)pos);
						
					} break;
					case BROADCAST('B', 'O', 16): {	// 気配情報_10本
						rc = bo16(*(broadcast_hdr_t *)pos);
						
					} break;
					case BROADCAST('E', 'B', 10): {	// 確定清算数値
						rc = eb10(*(broadcast_hdr_t *)pos);
						
					} break;
					
					/* unknown */
					default: {
						LOG4CXX_WARN(loggerPtr, "[" << broadcastType << ", size: << " << pSubscribedEvent->evelen_n << "] unknown");
					} break;
				}
				
				if(0 != rc){
					// nop
				}
				
				pos = end(pSubscribedEvent);
				pSubscribedEvent = (subscribed_event_t *)pos;
			}	// while(0 < pSubscribedEvent->evelen_n)
		}catch(std::exception &e){
			if(isRunning){
				LOG4CXX_ERROR(loggerPtr, e.what());
			}
		}
	}	// while(isRunning)
	
	LOG4CXX_DEBUG(loggerPtr, "processParser() finish.");
	return;
}

void JGATE::processWorker(void){
	int err = 0;
	
	LOG4CXX_INFO(loggerPtr, "omniapi_read_event_block, rcvlen: " << MAX_RESPONSE_SIZE << ", timeout: " << timeout);
	// XXX
	//
	while(NULL != omniapiSessionHandle && isRunning){
		int32_t rc;
		buffer_t buffer(MAX_RESPONSE_SIZE);
		
		// ref: OMnet_API_OSE_va2245.pdf, 6.3.18 omniapi_read_event_block-Blocking Read Event
		// timeout: 5-10 sec
		// waittype: OMNIAPI_BDXBUFFER_ATLEAST_ONE, omniapi_read_event_ext_ex() READEV_OPTMSK_MANY format
		unsigned int buflen = buffer.capacity();
		rc = omniapi_read_event_block(omniapiSessionHandle, OMNI_EVTTYP_ALL, buffer.data(), &buflen, timeout, OMNIAPI_BDXBUFFER_ATLEAST_ONE);
		if(OMNIAPI_SUCCESS <= rc){
			if(NULL != omniapiSessionHandle){
				buffer.resize(buflen);
				
				workerQueue.push(buffer);
			}
			err = 0;
		}else if(OMNIAPI_NOT_FOUND == rc){
			// nop
			LOG4CXX_DEBUG(loggerPtr, "OMNIAPI_NOT_FOUND");
		}else{
			if(NULL != omniapiSessionHandle){
				LOG4CXX_ERROR(loggerPtr, "rc: " << rc << " - " << omniapiMessage(rc));
				switch(rc){
					case -2008: {
						exit(rc);
					}; break;
					default: {
					} break;
				}
			}
			err++;
		}
	}	// while
	
	LOG4CXX_DEBUG(loggerPtr, "processWorker() finish.");
	return;
}

int JGATE::subscribeBroadcast(const show_subscr_list_t *pShowSubscrList){
	buffer_t buffer(MAX_REQUEST_SIZE);
	uint32_t cstatus;
	
	set_event_list_t *pSetEventList = (set_event_list_t *)buffer.data();
	pSetEventList->buflen_i = 0;
	
	int items = 0;
	for(unsigned int i = 0; i < pShowSubscrList->objects_u; i++){
		const auth_infobj_t &authInfobj = pShowSubscrList->assobj_x[i];
		LOG4CXX_TRACE(loggerPtr, "[" << i << "/" << pShowSubscrList->objects_u << " " << authInfobj << "]");
		
		if(0 == pShowSubscrList->assobj_x[i].force_u){
			// リクエスト最大サイズを超えるため、現時点まで構築したリストを要求
			if(buffer.capacity() < pSetEventList->buflen_i + sizeof(subscr_item_t)){
				
				cstatus = omniapi_set_event_ex(omniapiSessionHandle, 1, (char *)pSetEventList);
				if(OMNIAPI_SUCCESS != cstatus){
					LOG4CXX_ERROR(loggerPtr, "omniapi_set_event_ex failed. - " <<  omniapiMessage(cstatus));
				}
				items = 0;
			}
			
			pSetEventList->subitm_x[items].infobj_x = authInfobj.infobj_x;
			pSetEventList->subitm_x[items].handle_u = 0;
			pSetEventList->subitm_x[items].status_i = 0;
			
			if(0 < items){
				pSetEventList->buflen_i += sizeof(subscr_item_t);
			}else{
				pSetEventList->buflen_i = sizeof(set_event_list_t);
			}
			
			items++;
		}
	}
	if(0 < items){
		cstatus = omniapi_set_event_ex(omniapiSessionHandle, 1, (char *)pSetEventList);
	}
	
	return 0;
}

int JGATE::subscribe(buffer_t &buffer){
	int32_t cstatus;
	
	/* 5.2.4 - 2. ブロードキャストサブスクライブ */
	unsigned int buflen = buffer.capacity();
	cstatus = omniapi_read_event_ext_ex(omniapiSessionHandle, OMNI_EVTTYP_SHOW_SUBSCR, buffer.data(), &buflen, 0, 0);
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "omniapi_read_event_ext_ex(OMNI_EVTTYP_SHOW_SUBSCR) failed. - " << omniapiMessage(cstatus));
		return cstatus;
	}
	LOG4CXX_INFO(loggerPtr, "omniapi_read_event_ext_ex(OMNI_EVTTYP_SHOW_SUBSCR) success.");
	
	const show_subscr_list_t *pShowSubscrList = (show_subscr_list_t *)buffer.data();
	
	// ブロードキャストサブスクライブ
	cstatus = subscribeBroadcast(pShowSubscrList);
	if(0 != cstatus){
		return cstatus;
	}
	
	return cstatus;
}


int JGATE::logout(void){
	int32_t cstatus, txstat;
	
	if(NULL != omniapiSessionHandle){
		cstatus = omniapi_logout_ex(omniapiSessionHandle, &txstat);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "omniapi_logout_ex() failed. - " << omniapiMessage(cstatus));
		}
		LOG4CXX_INFO(loggerPtr, "omniapi_logout_ex() success.");
		
		omniapi_close_session(omniapiSessionHandle);
	}
	
	omniapiSessionHandle = NULL;
	
	return 0;
}

/*
 * ref: J-GATE接続仕様解説書 5.2 初期処理シーケンス
 */

/* 5.2.1
 * 5.2.2
 * 5.2.3
 */
int JGATE::login(bool isForce){
	// 通常ログイン
	omni_login_t omniLogin;
	std::memset(&omniLogin, 0, sizeof(omni_login_t));
	std::strncpy(omniLogin.user_s, user.c_str(), sizeof(omniLogin.user_s));
	std::strncpy(omniLogin.pass_s, pass.c_str(), sizeof(omniLogin.pass_s));
	std::strncpy(omniLogin.gateway_node_s, gatewayNode.c_str(), sizeof(omniLogin.gateway_node_s));
	omniLogin.port_u = port;
	strncpy(omniLogin.appl_ident_s, applIdent.c_str(), sizeof(omniLogin.appl_ident_s));
	if(isForce){
		omniLogin.forced_u = LOGIN_FORCED;
	}else{
		omniLogin.forced_u = LOGIN_NORMAL;
	}
	
	cstatus = omniapi_login_ex(omniapiSessionHandle, &txstat, &omniLogin);
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "omniapi_login_ex() failed. - " << omniapiMessage(cstatus) << ", user: " << user << ", pass: " << pass << ", gatewayNode: " << gatewayNode << ", port: " << port << ", applIdent: " << applIdent);
		
	}else{
		LOG4CXX_INFO(loggerPtr, "omniapi_login_ex() success. - user: " << user << ", pass: " << pass << ", gatewayNode: " << gatewayNode << ", applIdent: " << applIdent);
	}
	
	return cstatus;
}

/*
 * 5.2.4
 */
int JGATE::init(bool isForce, const std::string newpasswd){
	int rc;
	int32_t cstatus, txstat;
	
	// セッション作成
	omniapiSessionHandle = omniapi_create_session();
	
	// コンカレント・ブロードキャスト設定
	omniapi_set_option_ex(omniapiSessionHandle, OMNIAPI_OPT_CONCURRENT_BDX, OMNIAPI_OPVAL_ENABLE);
	
	// 
	rc = login(isForce);
	
	// パスワード変更
	if(!newpasswd.empty()){
		omni_set_password_t omniSetPassword;
		std::memset(&omniSetPassword, 0, sizeof(omni_set_password_t));
		std::strncpy(omniSetPassword.pass_s, pass.c_str(), sizeof(omniSetPassword.pass_s));
		std::strncpy(omniSetPassword.new_pass_s, newpasswd.c_str(), sizeof(omniSetPassword.new_pass_s));
		
		cstatus = omniapi_set_newpwd_ex(omniapiSessionHandle, &txstat, &omniSetPassword);
		if(OMNIAPI_SUCCESS != cstatus){
			LOG4CXX_ERROR(loggerPtr, "omniapi_set_newpwd_ex() failed. - " << omniapiMessage(cstatus));
		}
		LOG4CXX_INFO(loggerPtr, "omniapi_set_newpwd_ex() success. - passwd: " << pass << ", newpasswd: " << newpasswd);
		rc = cstatus;
	}
	
	// 
	if(OMNIAPI_SUCCESS != rc){
		return cstatus;
	}
	
	unsigned int buflen;
	buffer_t buffer(MAX_RESPONSE_SIZE);
	
	// user info ログ出力
	ex_user_code_t exUserCode;
	buflen = sizeof(ex_user_code_t);
	cstatus = omniapi_get_info_ex(omniapiSessionHandle, &txstat, OMNI_INFTYP_USERCODE, &buflen, &exUserCode);
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "omniapi_get_info_ex(OMNI_INFTYP_USERCODE) failed. - " << omniapiMessage(cstatus));
	}else{
		LOG4CXX_INFO(loggerPtr, "omniapi_get_info_ex(OMNI_INFTYP_USERCODE) success. - userId: " << std::setw(sizeof(exUserCode.user_id_s)) << exUserCode.user_id_s << ", customer: " << std::setw(sizeof(exUserCode.ex_customer_s)) << exUserCode.ex_customer_s << ", countryId: " << std::setw(sizeof(exUserCode.country_id_s)) << exUserCode.country_id_s);
	}
	
	unsigned int facilityId;
	buflen = sizeof(facilityId);
	cstatus = omniapi_get_info_ex(omniapiSessionHandle, &txstat, OMNI_INFTYP_FACTYP_E0, &buflen, &facilityId);
	if(OMNIAPI_SUCCESS != cstatus){
		LOG4CXX_ERROR(loggerPtr, "omniapi_get_info_ex(OMNI_INFTYP_FACTYP_E0) failed. -" << omniapiMessage(cstatus));
		return cstatus;
	}
	PUTLONG(ep0, facilityId);
	LOG4CXX_INFO(loggerPtr, "omniapi_get_info_ex(OMNI_INFTYP_FACTYP_E0) success. - ep0: " << ep0 << ", cstatus: " << cstatus << ", txstat: " << txstat);
	
	// DQ24 (取引所情報取得)
	rc = dq24(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ3(インストルメント・タイプ)要求
	rc = dq3(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ7(マーケットコード)要求
	rc = dq7(buffer, series{0, 0, 0, 0, 0, 0, 0});
	
	// DQ18(祝日取引実施日)要求
	rc = dq18(buffer, series{0, 0, 0, 0, 0, 0, 0});
	
	// DQ46(約定区分取得)要求
	rc = dq46(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ29(セッション情報)要求
	rc = dq29(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ120(原資産情報)要求
	rc = dq120(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ122(インストルメント・クラス)要求
	rc = dq122(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ124(インストルメント・シリーズ)要求
	rc = dq124(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ126(コンビネーション・シリーズ)要求
	rc = dq126(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// DQ68(取引日取得)
	for(auto it = da7Cache.begin(); da7Cache.end() != it; it++){
		rc = cq68(buffer, series_t{it->second.country_c, it->second.market_c, 0, 0, 0, 0, 0});
	}
	
	// IQ2147(基準値段取得要求)
	rc = iq2147(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// ブロードキャスト サブスクライブ
	rc = subscribe(buffer);
	
	// ML1(制限値段)要求
	rc = ml1(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// UQ9, 
	rc = uq9(buffer, search_series_t{0, 0, 0, 0, 0, 0, 0});
	
	// IQ21, 全ベースライン取得
	rc = iq21(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	// ユーザーレディ
	rc = ui1(buffer, series_t{0, 0, 0, 0, 0, 0, 0});
	
	return OMNIAPI_SUCCESS;
}

int JGATE::start(void){
	pParser = new std::thread(&JGATE::processParser, this);
	pParser->detach();
	
	pWorker = new std::thread(&JGATE::processWorker, this);
	pWorker->detach();
	
	return 0;
}

int JGATE::stop(void){
	isRunning = false;
	
	try{
		workerQueue.abort();
	}catch(std::exception &e){
		LOG4CXX_DEBUG(loggerPtr, e.what());
	}
	
	return 0;
}

int JGATE::release(void){
	logout();
	
	return 0;
}

