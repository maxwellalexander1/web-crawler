# Web Crawler 

This project is for mainly just an outlet for me to learn both Go and web crawling.

# What is web crawling?

Web crawling is the process of having an automated bot or "spider" that systemtically combs through the web to discover and catalog web pages in an attempt to find something specific. This specific thing may be something like data for price comparisons, monitoring changes or for gathering training data for LLMs. 

# How does it work?

Web crawling works by begining with an initial seed list. A seed list is just a set of known URLs and sitemaps to base our search on initially. 

We will next check the rules of each site we visit using their robot.txt file and meta tags to see what the page allows to be accessed or indexed.

Furthermore, we will then download the content of the pages we are visiting, read the text and data, and pull any links to pages that span from this page.

We will then add the newly discovered links into a queue to be visited later then prioritizing what site comes next in the queue and revisiting any sites we have not visited recently to index any changes that might have occured.

# What will my web crawler store and crawl?

My web crawler will crawl the popular western news sites and any independent sources like social media for any information on the stock market. 

# What statistics will I measure?

I will measure how fast the web crawler is able to index sites and how reliable the web crawler is. Specifically uptime, throughput and latency.


