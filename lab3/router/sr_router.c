/**********************************************************************
 * file:  sr_router.c
 * date:  Mon Feb 18 12:50:42 PST 2002
 * Contact: casado@stanford.edu
 *
 * Description:
 *
 * This file contains all the functions that interact directly
 * with the routing table, as well as the main entry method
 * for routing.
 *
 **********************************************************************/

#include <stdio.h>
#include <assert.h>


#include "sr_if.h"
#include "sr_rt.h"
#include "sr_router.h"
#include "sr_protocol.h"
#include "sr_arpcache.h"
#include "sr_utils.h"

#define ETHERNET_HEADER_SIZE 14
#define ICMPTYPE3LENGTH (sizeof(sr_ethernet_hdr_t) + sizeof(sr_ip_hdr_t) + sizeof(sr_icmp_t3_hdr_t))

/*---------------------------------------------------------------------
 * Method: sr_init(void)
 * Scope:  Global
 *
 * Initialize the routing subsystem
 *
 *---------------------------------------------------------------------*/

void sr_init(struct sr_instance* sr)
{
    /* REQUIRES */
    assert(sr);

    /* Initialize cache and cache cleanup thread */
    sr_arpcache_init(&(sr->cache));

    pthread_attr_init(&(sr->attr));
    pthread_attr_setdetachstate(&(sr->attr), PTHREAD_CREATE_JOINABLE);
    pthread_attr_setscope(&(sr->attr), PTHREAD_SCOPE_SYSTEM);
    pthread_attr_setscope(&(sr->attr), PTHREAD_SCOPE_SYSTEM);
    pthread_t thread;

    pthread_create(&thread, &(sr->attr), sr_arpcache_timeout, sr);
    
    /* Add initialization code here! */

} /* -- sr_init -- */

/*---------------------------------------------------------------------
 * Method: sr_handlepacket(uint8_t* p,char* interface)
 * Scope:  Global
 *
 * This method is called each time the router receives a packet on the
 * interface.  The packet buffer, the packet length and the receiving
 * interface are passed in as parameters. The packet is complete with
 * ethernet headers.
 *
 * Note: Both the packet buffer and the character's memory are handled
 * by sr_vns_comm.c that means do NOT delete either.  Make a copy of the
 * packet instead if you intend to keep it around beyond the scope of
 * the method call.
 *
 *---------------------------------------------------------------------*/

void sr_handlepacket(struct sr_instance* sr,
        uint8_t * packet/* lent */,
        unsigned int len,
        char* interface/* lent */)
{
  /* REQUIRES */
  assert(sr);
  assert(packet);
  assert(interface);

  printf("*** -> Received packet of length %d from %s\n",len,interface);

  /* fill in code here */
  uint16_t ether_type = checkARPOrIP(packet);
  if (ether_type == ethertype_ip)
  {
    /*Handle IP packet*/ 
    sr_ip_hdr_t *ip_header = (sr_ip_hdr_t *)malloc(sizeof(sr_ip_hdr_t));
    memcpy(ip_header, packet + ETHERNET_HEADER_SIZE, sizeof(sr_ip_hdr_t));
    
    /*Check destionation IP address*/ 
    if (checkDestIPAddr(sr, ip_header->ip_dst)){
      /* Packet dest is Router itself*/ 
      if (ip_protocol_icmp == ip_header->ip_p){
        /*Handle ICMP message*/ 
      } else {

      }
    } else {
      /*Forward the packet to the next hop*/ 

    }
  }
  else
  {
    /*Handle ARP packet*/ 
    sr_arp_hdr_t *arp_header = (sr_arp_hdr_t *)malloc(sizeof(sr_arp_hdr_t));
    memcpy(arp_header, packet + ETHERNET_HEADER_SIZE, sizeof(sr_arp_hdr_t));
  }

}/* end sr_ForwardPacket */

uint16_t checkARPOrIP(uint8_t *packet)
{
  /*Check ethernet type of the packet (IP or ARP)*/
  sr_ethernet_hdr_t *ethernet_hdr = (sr_ethernet_hdr_t *)malloc(ETHERNET_HEADER_SIZE);
  uint16_t ether_type;

  memcpy(ethernet_hdr, packet, sizeof(ETHERNET_HEADER_SIZE));
  ether_type = ntohs(ethernet_hdr->ether_type);

  free(ethernet_hdr);

  if (ether_type == ethertype_ip)
  {
    return ethertype_ip;
  }
  return ethertype_arp;
}

uint8_t checkDestIPAddr(struct sr_instance *sr, uint32_t ip_dest){
  struct sr_if* if_node = sr->if_list;

  while (if_node != NULL){

    if (if_node->ip == ip_dest){
      return TRUE;
    }

    if_node = if_node->next;
  }

  return FALSE;
}

void processICMPEchoReq(struct sr_instance *sr, uint8_t *packet, 
  unsigned int len, char *interface){
  uint8_t *sent_pkt = (uint8_t*)malloc(len);
  char tmp_hwaddr[ETHER_ADDR_LEN];
  uint32_t tmp_ip;

  memcpy(sent_pkt, packet, len);
  sr_ethernet_hdr_t *ether_header = (sr_ethernet_hdr_t *)sent_pkt;
  sr_ip_hdr_t *ip_header = (sr_ip_hdr_t*)(sent_pkt + sizeof(sr_ethernet_hdr_t));
  sr_icmp_hdr_t *icmp_header = (sr_icmp_hdr_t*)(sent_pkt + sizeof(sr_ethernet_hdr_t) + sizeof(sr_ip_hdr_t));

  icmp_header->icmp_type = 0;
  icmp_header->icmp_code = 0;
  icmp_header->icmp_sum = 0;
  icmp_header->icmp_sum = cksum(icmp_header, 64);

  memcpy(tmp_hwaddr, ether_header->ether_dhost, ETHER_ADDR_LEN);
  memcpy(ether_header->ether_dhost, ether_header->ether_shost, ETHER_ADDR_LEN);
  memcpy(ether_header->ether_shost, tmp_hwaddr, ETHER_ADDR_LEN);

  tmp_ip = ip_header->ip_dst;
  ip_header->ip_dst = ip_header->ip_src;
  ip_header->ip_src = tmp_ip;
  ip_header->ip_sum = 0;
  ip_header->ip_sum = cksum((uint8_t *)ip_header, sizeof(sr_ip_hdr_t));

  sr_send_packet(sr, sent_pkt, len, interface);

  free(sent_pkt);
}

void makeICMP(struct sr_instance* sr, uint8_t* recv_packet, unsigned int len,uint8_t type, uint8_t code, uint8_t *sent_pkt){
  memset(sent_pkt, 0, ICMPTYPE3LENGTH);

  sr_ethernet_hdr_t *sent_ether_header = (sr_ethernet_hdr_t *)sent_pkt;
  sr_ip_hdr_t *sent_ip_header = (sr_ip_hdr_t*)(sent_pkt + sizeof(sr_ethernet_hdr_t));
  sr_icmp_hdr_t *sent_icmp_header = (sr_icmp_hdr_t*)(sent_pkt + sizeof(sr_ethernet_hdr_t) + sizeof(sr_ip_hdr_t));

  sr_ethernet_hdr_t * recv_ether_header = (sr_ethernet_hdr_t *) recv_packet;
	sr_ip_hdr_t * recv_ip_header = (sr_ip_hdr_t *) (recv_packet + sizeof(sr_ethernet_hdr_t));

  sent_icmp_header->icmp_type = type;
  sent_icmp_header->icmp_code = code;
  memcpy(sent_icmp_header->data, (char *)recv_ip_header, ICMP_DATA_SIZE);
  sent_icmp_header->icmp_sum = cksum(sent_icmp_header, sizeof(sr_icmp_t3_hdr_t));


  /* STOP HERE LAST TIME*/
  memcpy(tmp_hwaddr, ether_header->ether_dhost, ETHER_ADDR_LEN);
  memcpy(ether_header->ether_dhost, ether_header->ether_shost, ETHER_ADDR_LEN);
  memcpy(ether_header->ether_shost, tmp_hwaddr, ETHER_ADDR_LEN);

  tmp_ip = ip_header->ip_dst;
  ip_header->ip_dst = ip_header->ip_src;
  ip_header->ip_src = tmp_ip;
  ip_header->ip_sum = 0;
  ip_header->ip_sum = cksum((uint8_t *)ip_header, sizeof(sr_ip_hdr_t));
}