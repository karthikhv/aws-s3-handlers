'use client';

import React from 'react';
import { motion } from 'framer-motion';

/**
 * Featured Projects Section
 * Alternating layout matching Nick Velten's style
 */
const FeaturedProjectsSection: React.FC = () => {
  const projects = [
    {
      title: 'Drydrnks',
      subtitle: 'E-commerce Platform',
      description:
        'E-commerce website for a retail company in India supplying exclusive non-alcoholic drinks. Fully designed and developed solo.',
      tags: ['Shopify', 'Liquid', 'HTML/CSS', 'JavaScript'],
    },
    {
      title: 'iOceane',
      subtitle: 'Digital Marketing Website',
      description:
        'WordPress-based website for a digital marketing company. Built complete responsive platform with SEO optimization.',
      tags: ['WordPress', 'Elementor', 'SEO'],
    },
    {
      title: 'Organic Express',
      subtitle: 'E-commerce Store',
      description:
        'Full e-commerce platform for organic products. Focused on natural and healthy living with conversion optimization.',
      tags: ['Shopify', 'HTML/CSS', 'JavaScript', 'SEO'],
    },
    {
      title: 'SmartTab Toolkit',
      subtitle: 'Chrome Extension',
      description:
        'Built and published a Chrome extension improving tab productivity and workflow efficiency for millions of users.',
      tags: ['Chrome Web Store', 'JavaScript', 'Extensions'],
      url: 'https://chromewebstore.google.com/detail/smarttab-toolkit/ikoahjlgaejeopeejdpkkdimlohbmbfo',
    },
    {
      title: 'GDP Predictor with AI',
      subtitle: 'Time-Series Forecasting',
      description:
        'Time-series forecasting model with AI interpretation layer. Live production application using Streamlit.',
      tags: ['Python', 'TensorFlow', 'Streamlit', 'Time Series'],
      url: 'https://gdpwithai.streamlit.app/',
    },
  ];

  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.15, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0 },
    visible: { opacity: 1, transition: { duration: 0.6 } },
  };

  return (
    <section id="work" className="py-20 md:py-32 border-t border-dark-border">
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
            Featured Work
          </motion.h2>

          {/* Projects */}
          <motion.div variants={itemVariants}>
            {projects.map((project, index) => {
              const isEven = index % 2 === 0;
              return (
                <div
                  key={index}
                  className={`grid grid-cols-1 md:grid-cols-2 gap-12 md:gap-20 py-16 md:py-24 border-b border-dark-border last:border-b-0`}
                >
                  {/* Content */}
                  <motion.div
                    className={`flex flex-col justify-center ${!isEven && 'md:order-2'}`}
                    initial={{ opacity: 0, y: 20 }}
                    whileInView={{ opacity: 1, y: 0 }}
                    viewport={{ once: true }}
                    transition={{ duration: 0.6 }}
                  >
                    <h3 className="text-4xl md:text-5xl font-bold text-light-text mb-2">
                      {project.title}
                    </h3>
                    <p className="text-sm text-light-muted uppercase tracking-wide font-semibold mb-6">
                      {project.subtitle}
                    </p>
                    <p className="text-light-muted text-base md:text-lg leading-relaxed mb-8 font-light">
                      {project.description}
                    </p>

                    {/* Tags */}
                    <div className="flex flex-wrap gap-2 mb-8">
                      {project.tags.map((tag, i) => (
                        <span
                          key={i}
                          className="px-3 py-1 text-xs font-medium border border-dark-border rounded text-light-muted"
                        >
                          {tag}
                        </span>
                      ))}
                    </div>

                    {/* Link */}
                    {project.url && (
                      <motion.a
                        href={project.url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-2 text-light-text font-semibold border-b border-transparent hover:border-light-text transition-all duration-300 w-fit text-sm"
                        whileHover={{ x: 4 }}
                      >
                        View Project →
                      </motion.a>
                    )}
                  </motion.div>

                  {/* Image Placeholder */}
                  <motion.div
                    className={`${!isEven && 'md:order-1'}`}
                    initial={{ opacity: 0, y: 20 }}
                    whileInView={{ opacity: 1, y: 0 }}
                    viewport={{ once: true }}
                    transition={{ duration: 0.6, delay: 0.1 }}
                  >
                    <div className="bg-dark-surface border border-dark-border rounded-lg aspect-square flex items-center justify-center">
                      <p className="text-light-muted text-sm text-center">project showcase</p>
                    </div>
                  </motion.div>
                </div>
              );
            })}
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default FeaturedProjectsSection;
