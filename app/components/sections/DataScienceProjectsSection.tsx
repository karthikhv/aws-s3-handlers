'use client';

import React from 'react';
import { motion } from 'framer-motion';
import Tag from '../ui/Tag';

/**
 * Data Science Projects Section
 * Grid of data science/analytics projects
 */
const DataScienceProjectsSection: React.FC = () => {
  const projects = [
    {
      title: 'Spotify Data Analysis',
      description: 'Comprehensive analysis of Spotify dataset exploring music trends and patterns',
      tags: ['Python', 'Pandas', 'Matplotlib', 'Data Analysis'],
    },
    {
      title: 'Job Trends in Data Science',
      description: 'Analysis of job market trends for data science roles across regions',
      tags: ['Python', 'SQL', 'Data Visualization'],
    },
    {
      title: 'IMDB Web Scraper',
      description: 'Automated web scraping solution for IMDB movie data and analytics',
      tags: ['Python', 'BeautifulSoup', 'Web Scraping'],
    },
    {
      title: 'Shopify Sales Funnel Dashboard',
      description: 'Interactive dashboard analyzing conversion funnels and customer journey',
      tags: ['Power BI', 'SQL', 'Analytics'],
    },
    {
      title: 'Emotional State Assessor',
      description: 'Streamlit NLP application for analyzing emotional states from text',
      tags: ['Python', 'NLP', 'Streamlit', 'ML'],
    },
    {
      title: 'IMDB Top Movies Analysis',
      description: 'Statistical analysis of top-rated movies and rating patterns',
      tags: ['Python', 'Statistics', 'Data Analysis'],
    },
  ];

  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.1, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.6 },
    },
  };

  const projectVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.5 },
    },
  };

  return (
    <section className="py-20 md:py-32 border-t border-dark-border">
      <div className="container-max">
        <motion.div
          initial="hidden"
          whileInView="visible"
          viewport={{ once: true, margin: '-100px' }}
          variants={containerVariants}
        >
          {/* Section Header */}
          <motion.h2
            className="text-5xl md:text-7xl font-bold text-light-text mb-16 md:mb-24"
            style={{ letterSpacing: '0.08em' }}
            variants={itemVariants}
          >
            Data & Analytics
          </motion.h2>

          {/* Projects Grid */}
          <motion.div
            className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6 md:gap-8"
            variants={containerVariants}
          >
            {projects.map((project, index) => (
              <motion.div
                key={index}
                className="border border-dark-border rounded-lg p-6 md:p-8 hover:border-light-muted transition-all duration-300"
                variants={projectVariants}
                whileHover={{ y: -4 }}
              >
                <h3 className="text-lg md:text-xl font-bold text-light-text mb-4">
                  {project.title}
                </h3>
                <p className="text-light-muted text-sm md:text-base leading-relaxed mb-5 font-light">
                  {project.description}
                </p>
                <div className="flex flex-wrap gap-2">
                  {project.tags.map((tag, i) => (
                    <Tag key={i} label={tag} variant="secondary" />
                  ))}
                </div>
              </motion.div>
            ))}
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default DataScienceProjectsSection;
